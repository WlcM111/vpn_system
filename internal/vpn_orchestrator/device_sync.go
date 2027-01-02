package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// ============================================================================
// Выдача и отзыв ключей устройств.
//
// Узел получает ключи только тех устройств, у которых что-то изменилось:
// повторная отправка заставила бы его пересоздать учётки остальных. Отзыв
// бывает двух видов: у человека закончился доступ — узел снимает всё, что
// держит для него; устройство отключено — ровно ключи этого устройства.
//
// Команда уходит в outbox той же транзакцией, что меняет учётки (C1).
// ============================================================================

// syncTarget — ключи одного устройства на одном узле.
type syncTarget struct {
	NodeID   string
	DeviceID int64
}

// syncResult — что получилось после выдачи.
type syncResult struct {
	// Feed — учётки по устройствам, в порядке пул-айтемов.
	Feed map[int64][]FeedItem
	// Commands — номера отправленных команд по серверам (server_key).
	Commands map[string][]string
}

// syncAccountTx приводит ключи устройств аккаунта к выбранным серверам и
// отправляет узлам то, что изменилось. force — ключи, которые нужно отправить,
// даже если отличий нет: так чинит сверка.
func (s *Service) syncAccountTx(ctx context.Context, tx pgx.Tx, access *AccessState, force map[syncTarget]struct{}) (*syncResult, error) {
	res := &syncResult{Feed: make(map[int64][]FeedItem), Commands: make(map[string][]string)}
	repo := s.repo.in(tx)
	accounts, err := repo.ListAccountKeys(ctx, []int64{access.TelegramID})
	if err != nil {
		return nil, err
	}
	keys := accounts[access.TelegramID]
	if len(keys.Devices) == 0 {
		return res, nil // человек ещё не добавил подписку ни на одно устройство
	}
	cat, err := s.catalog(ctx, repo)
	if err != nil {
		return nil, err
	}
	items := s.pickItems(cat.items, cat.servers, access.Status, keys.server, time.Now().UTC())
	if len(items) == 0 {
		return nil, ErrNoPoolItems
	}
	exhausted := map[string]struct{}{}
	if s.cfg.CDNQuota.Enabled && s.cfg.CDNQuota.Enforce {
		if exhausted, err = repo.ExhaustedNodesForUser(ctx, access.TelegramID); err != nil {
			return nil, err
		}
	}

	byNode := make(map[string]*nodeBatch)
	var order []string
	for _, deviceID := range keys.Devices {
		feed := make([]FeedItem, 0, len(items))
		states := make(map[string]*credentialSyncState, len(items))
		for _, item := range items {
			c := keys.Creds[credentialKey{deviceID, item.ItemKey}]
			if !c.issued(item) || c.AccessRev < access.AccessRev || c.TelegramID != access.TelegramID {
				if c, err = s.repo.EnsureCredentialTx(ctx, tx, access.TelegramID, deviceID, access.AccessRev, item); err != nil {
					return nil, err
				}
				c.stale = true
			}
			states[item.ItemKey] = c
			feed = append(feed, FeedItem{PoolItem: item, Credential: c.UserCredential})
		}
		res.Feed[deviceID] = feed

		for _, target := range s.buildNodeTargets(access, feed, cat.endpoints, exhausted) {
			if _, forced := force[syncTarget{target.NodeID, deviceID}]; !forced && !changed(target, states) {
				continue
			}
			b := byNode[target.NodeID]
			if b == nil {
				b = &nodeBatch{serverKey: target.ServerKey}
				byNode[target.NodeID] = b
				order = append(order, target.NodeID)
			}
			b.profiles = append(b.profiles, target.Profiles...)
			b.keys = append(b.keys, sentKeys{DeviceID: deviceID, ItemKeys: target.ItemKeys, Hash: target.Hash})
		}
	}
	if s.producer == nil {
		return res, nil
	}
	for _, nodeID := range order {
		b := byNode[nodeID]
		cmd := kafkacontracts.NodeSyncUserCommand{
			Type:        kafkacontracts.VPNCommandNodeSyncUser,
			CommandID:   uuid.NewString(),
			NodeID:      nodeID,
			ServerKey:   b.serverKey,
			TelegramID:  access.TelegramID,
			AccessRev:   access.AccessRev,
			AccessUntil: nodeAccessUntil(access),
			Profiles:    b.profiles,
			CreatedAt:   time.Now().UTC(),
		}
		if err := addNodeCommandTx(ctx, tx, nodeID, string(cmd.Type), &cmd); err != nil {
			return nil, err
		}
		if err := s.repo.MarkCredentialsSentTx(ctx, tx, nodeID, cmd.CommandID, b.keys); err != nil {
			return nil, err
		}
		res.Commands[b.serverKey] = append(res.Commands[b.serverKey], cmd.CommandID)
	}
	return res, nil
}

// nodeBatch — содержимое одной команды узлу.
type nodeBatch struct {
	serverKey string
	profiles  []kafkacontracts.VPNNodeUserProfile
	keys      []sentKeys
}

// changed — узел ещё не получал ключи устройства в таком виде.
func changed(target nodeTarget, states map[string]*credentialSyncState) bool {
	for _, key := range target.ItemKeys {
		if c := states[key]; c.stale || c.DesiredHash != target.Hash {
			return true
		}
	}
	return false
}

// syncEventTx — выдача по событию подписки. Нет ни одного подходящего сервера —
// это ошибка настройки, а не события: повторять его незачем, ключи выдаст
// сверка, когда сервер появится.
func (s *Service) syncEventTx(ctx context.Context, tx pgx.Tx, access *AccessState) error {
	_, err := s.syncAccountTx(ctx, tx, access, nil)
	if errors.Is(err, ErrNoPoolItems) {
		slog.Error("no server for a user with access, keys will be issued by reconcile",
			"telegram_id", access.TelegramID, "status", access.Status)
		return nil
	}
	if err != nil {
		return fmt.Errorf("sync keys tg=%d: %w", access.TelegramID, err)
	}
	return nil
}

// syncAccount — выдача вне события (admin API): все ключи человека
// отправляются заново.
func (s *Service) syncAccount(ctx context.Context, accountID int64) error {
	return pgx.BeginFunc(ctx, s.repo.pool, func(tx pgx.Tx) error {
		if err := s.repo.LockUserAccessTx(ctx, tx, accountID); err != nil {
			return err
		}
		access, err := s.repo.GetActiveAccessTx(ctx, tx, accountID)
		if err != nil {
			return err
		}
		if access == nil {
			return ErrAccessDenied
		}
		keys, err := s.repo.in(tx).ListAccountKeys(ctx, []int64{accountID})
		if err != nil {
			return err
		}
		if len(keys[accountID].Devices) == 0 {
			return errNoDevices
		}
		force := make(map[syncTarget]struct{})
		cat, err := s.catalog(ctx, s.repo.in(tx))
		if err != nil {
			return err
		}
		for _, item := range cat.items {
			for _, id := range keys[accountID].Devices {
				force[syncTarget{item.NodeID, id}] = struct{}{}
			}
		}
		_, err = s.syncAccountTx(ctx, tx, access, force)
		return err
	})
}

// errNoDevices — отправлять нечего: подписка не добавлена ни на одно устройство.
var errNoDevices = errors.New("the account has no active devices")

// revokeAccountTx снимает доступ человека со всех узлов: подписка закончилась.
func (s *Service) revokeAccountTx(ctx context.Context, tx pgx.Tx, accountID, accessRev int64, reason string) error {
	if s.producer == nil {
		return nil
	}
	creds, err := s.repo.DisableAccountCredentialsTx(ctx, tx, accountID, accessRev)
	if err != nil {
		return err
	}
	return s.revokeKeysTx(ctx, tx, accountID, accessRev, reason, "", creds)
}

// revokeLostDevicesTx снимает ключи устройств, у которых доступа больше нет, и
// прежние ключи устройства returned (0 — такого нет). Остальные устройства
// человека не затрагиваются.
func (s *Service) revokeLostDevicesTx(ctx context.Context, tx pgx.Tx, accountID, accessRev, returned int64, reason string) (int, error) {
	if s.producer == nil {
		return 0, nil
	}
	creds, err := s.repo.DisableLostCredentialsTx(ctx, tx, accountID, accessRev, returned)
	if err != nil || len(creds) == 0 {
		return 0, err
	}
	return len(creds), s.revokeKeysTx(ctx, tx, accountID, accessRev, reason, kafkacontracts.RevokeScopeListedProfiles, creds)
}

// dropFormerKeysTx — устройство снова заняло место: ключи, которые были у него
// до этого, больше не действуют. Обычно их уже снял ApplyDevicesChanged, но
// приложение могло опередить событие. После перевыпуска ссылки прежний ключ есть
// и у тех, от кого её закрыли, — оставлять его нельзя.
func (s *Service) dropFormerKeysTx(ctx context.Context, tx pgx.Tx, access *AccessState, deviceID int64) error {
	rev, err := s.repo.AccountCredentialsRevTx(ctx, tx, access.TelegramID)
	if err != nil {
		return err
	}
	_, err = s.revokeLostDevicesTx(ctx, tx, access.TelegramID, max(rev, access.AccessRev), deviceID, "device_returned")
	return err
}

// revokeKeysTx отправляет узлам отзыв перечисленных ключей.
//
// scope пустой — узел снимает и всё остальное, что держит для этого человека:
// список профилей строится по текущим эндпоинтам, а на узле мог остаться
// инбаунд, который из настроек уже убрали.
func (s *Service) revokeKeysTx(ctx context.Context, tx pgx.Tx, accountID, accessRev int64, reason string, scope kafkacontracts.RevokeScope, creds []*credentialSyncState) error {
	if len(creds) == 0 {
		return nil
	}
	cat, err := s.catalog(ctx, s.repo.in(tx))
	if err != nil {
		return err
	}
	byNode := make(map[string]*nodeBatch)
	revs := make(map[string]int64)
	var order []string
	for _, c := range creds {
		if c.NodeID == "" {
			continue
		}
		b := byNode[c.NodeID]
		if b == nil {
			b = &nodeBatch{serverKey: c.ServerKey}
			byNode[c.NodeID] = b
			revs[c.NodeID] = accessRev
			order = append(order, c.NodeID)
		}
		// Узел не выполняет команду с ревизией ниже применённой.
		revs[c.NodeID] = max(revs[c.NodeID], c.AccessRev)
		// CDN-профиль включается всегда: иначе на узле осталась бы активная
		// CDN-учётка.
		b.profiles = append(b.profiles, s.keyProfiles(cat, c)...)
	}
	for _, nodeID := range order {
		cmd := kafkacontracts.NodeRevokeUserCommand{
			Type:       kafkacontracts.VPNCommandNodeRevokeUser,
			CommandID:  uuid.NewString(),
			NodeID:     nodeID,
			ServerKey:  byNode[nodeID].serverKey,
			TelegramID: accountID,
			AccessRev:  revs[nodeID],
			Reason:     reason,
			Scope:      scope,
			Profiles:   byNode[nodeID].profiles,
			CreatedAt:  time.Now().UTC(),
		}
		if err := addNodeCommandTx(ctx, tx, nodeID, string(cmd.Type), &cmd); err != nil {
			return err
		}
	}
	return nil
}

// keyProfiles — все профили, под которыми ключ мог быть заведён на узле.
func (s *Service) keyProfiles(cat *catalog, c *credentialSyncState) []kafkacontracts.VPNNodeUserProfile {
	return s.buildUserProfilesWithHysteria(kafkacontracts.VPNNodeUserProfile{
		ItemKey:    c.ItemKey,
		InboundTag: c.InboundTag,
		Email:      c.Email,
		VLESSUUID:  c.VLESSUUID,
	}, c.ServerKey, cat.endpoints.cdn, cat.endpoints.xhttp, cat.endpoints.reality, cat.endpoints.hysteria, false)
}

// addNodeCommandTx ставит команду узлу в очередь. Ключ сообщения — узел: свои
// команды он получает в том порядке, в каком они отправлены.
func addNodeCommandTx(ctx context.Context, tx pgx.Tx, nodeID, eventType string, payload any) error {
	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "vpn-command",
		AggregateID:   nodeID,
		Topic:         commonkafka.TopicVPNCommands,
		MessageKey:    nodeID,
		EventType:     eventType,
		Payload:       payload,
	})
}

// ApplyDevicesChanged — состав устройств изменился: у отключённых ключи
// снимаются, возвращённые получают новые.
func (s *Service) ApplyDevicesChanged(ctx context.Context, tx pgx.Tx, event *kafkacontracts.SubscriptionDevicesChangedEvent) error {
	if event == nil {
		return nil
	}
	accountID, err := s.repo.in(tx).EffectiveAccount(ctx, event.TelegramID)
	if err != nil {
		return err
	}
	if err := s.repo.LockUserAccessTx(ctx, tx, accountID); err != nil {
		return err
	}
	rev, err := s.repo.AccountCredentialsRevTx(ctx, tx, accountID)
	if err != nil {
		return err
	}
	access, err := s.repo.GetActiveAccessTx(ctx, tx, accountID)
	if err != nil {
		return err
	}
	if access != nil {
		rev = max(rev, access.AccessRev)
	}
	if _, err := s.revokeLostDevicesTx(ctx, tx, accountID, rev, 0, "device_"+event.Reason); err != nil {
		return err
	}
	if access == nil {
		return nil
	}
	return s.syncEventTx(ctx, tx, access)
}
