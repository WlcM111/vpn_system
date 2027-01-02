package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	commonkafka "vpn-platform/internal/common/kafka"
	commonmetrics "vpn-platform/internal/common/metrics"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
)

// ============================================================================
// Подписка для устройства.
//
// Устройство узнаётся по номеру, который передаёт приложение (internal/devices).
// Знакомое с выданными ключами получает ответ без единой записи в базу — так
// проходит почти каждое обновление. Новое занимает место, ему выписываются
// ключи, и ответ немного ждёт, пока узлы их примут.
// ============================================================================

// deviceRefusal — подписка действует, но этому устройству доступ не положен.
type deviceRefusal struct {
	Verdict       devices.Verdict
	Limit, Active int
}

func (e *deviceRefusal) Error() string { return "device is not admitted: " + string(e.Verdict) }

// deviceFeed возвращает ключи устройства и эндпоинты, по которым из них
// собираются ссылки. token — ссылка, по которой пришло приложение.
func (s *Service) deviceFeed(ctx context.Context, token string, access *AccessState, id devices.Identity) ([]FeedItem, transportEndpoints, error) {
	enforce := devices.LimitEnabled()
	now := time.Now().UTC()
	var d *devices.Device
	var err error
	if id.Known() {
		d, err = devices.Find(ctx, s.repo.pool, access.TelegramID, id)
	} else {
		d, err = devices.FindShared(ctx, s.repo.pool, access.TelegramID, enforce, now)
	}
	if err != nil && !errors.Is(err, devices.ErrNotFound) {
		return nil, transportEndpoints{}, err
	}
	if d != nil {
		if !d.Shared() && d.Stale(id, now) {
			if err := devices.Touch(ctx, s.repo.pool, d.ID, id, now); err != nil {
				slog.Warn("device details not saved", "telegram_id", access.TelegramID, "err", err)
			}
		}
		switch {
		case d.Status == devices.StatusBlocked:
			commonmetrics.DeviceVerdictsTotal.WithLabelValues(string(devices.VerdictBlocked)).Inc()
			return nil, transportEndpoints{}, &deviceRefusal{Verdict: devices.VerdictBlocked}
		case d.Active():
			feed, cat, err := s.issuedFeed(ctx, access, d.ID)
			if err != nil {
				return nil, transportEndpoints{}, err
			}
			if feed != nil {
				commonmetrics.DeviceVerdictsTotal.WithLabelValues(string(devices.VerdictActive)).Inc()
				return feed, cat.endpoints, nil
			}
		}
	}
	return s.admitDevice(ctx, token, access.TelegramID, id, enforce)
}

// issuedFeed собирает выданные ключи устройства. nil без ошибки — выдано не всё,
// что положено: сервер добавили или заменили.
func (s *Service) issuedFeed(ctx context.Context, access *AccessState, deviceID int64) ([]FeedItem, *catalog, error) {
	cat, err := s.catalog(ctx, s.repo)
	if err != nil {
		return nil, nil, err
	}
	accounts, err := s.repo.ListAccountKeys(ctx, []int64{access.TelegramID})
	if err != nil {
		return nil, nil, err
	}
	keys := accounts[access.TelegramID]
	items := s.pickItems(cat.items, cat.servers, access.Status, keys.server, time.Now().UTC())
	if len(items) == 0 {
		return nil, nil, ErrNoPoolItems
	}
	feed := make([]FeedItem, 0, len(items))
	for _, item := range items {
		c := keys.Creds[credentialKey{deviceID, item.ItemKey}]
		if !c.issued(item) {
			return nil, cat, nil
		}
		feed = append(feed, FeedItem{PoolItem: item, Credential: c.UserCredential})
	}
	return feed, cat, nil
}

// admitDevice решает, пускать ли устройство, и выписывает ему ключи.
func (s *Service) admitDevice(ctx context.Context, token string, accountID int64, id devices.Identity, enforce bool) ([]FeedItem, transportEndpoints, error) {
	var (
		adm  devices.Admission
		keys *syncResult
	)
	err := pgx.BeginFunc(ctx, s.repo.pool, func(tx pgx.Tx) error {
		var err error
		if adm, err = devices.AdmitTx(ctx, tx, accountID, id, enforce, time.Now().UTC()); err != nil {
			return err
		}
		// Ссылка и права читаются ещё раз, под замком подписки, который взял
		// AdmitTx: после первой проверки ссылку могли перевыпустить, а подписка
		// — закончиться.
		current, err := s.repo.in(tx).GetAccessByToken(ctx, token)
		if err != nil {
			return err
		}
		if adm.Notify {
			if err := notifyNoPlaceTx(ctx, tx, accountID, adm); err != nil {
				return err
			}
		}
		if adm.Verdict != devices.VerdictActive && adm.Verdict != devices.VerdictShared {
			return nil // устройство запомнено: владелец увидит его в списке
		}
		if err := s.repo.LockUserAccessTx(ctx, tx, current.TelegramID); err != nil {
			return err
		}
		access, err := s.repo.GetActiveAccessTx(ctx, tx, current.TelegramID)
		if err != nil {
			return err
		}
		if access == nil {
			return ErrAccessDenied
		}
		if adm.Added {
			if err := s.dropFormerKeysTx(ctx, tx, access, adm.Device.ID); err != nil {
				return err
			}
		}
		keys, err = s.syncAccountTx(ctx, tx, access, nil)
		return err
	})
	if err != nil {
		return nil, transportEndpoints{}, err
	}
	commonmetrics.DeviceVerdictsTotal.WithLabelValues(string(adm.Verdict)).Inc()
	if keys == nil {
		return nil, transportEndpoints{}, &deviceRefusal{Verdict: adm.Verdict, Limit: adm.Limit, Active: adm.Active}
	}
	if adm.Added {
		slog.Info("device connected", "telegram_id", accountID, "device_id", adm.Device.ID, "active", adm.Active, "limit", adm.Limit)
	}
	cat, err := s.catalog(ctx, s.repo)
	if err != nil {
		return nil, transportEndpoints{}, err
	}
	s.waitForNodes(ctx, cat, keys.Commands)
	return keys.Feed[adm.Device.ID], cat.endpoints, nil
}

// waitForNodes ждёт, пока узлы на связи примут новые ключи, но не дольше
// KeyWait. Не дождались — не беда: ключ заработает, когда команда дойдёт.
func (s *Service) waitForNodes(ctx context.Context, cat *catalog, commands map[string][]string) {
	if s.cfg.KeyWait <= 0 {
		return
	}
	now := time.Now().UTC()
	var ids []string
	for serverKey, list := range commands {
		if cat.nodeAlive(serverKey, s.cfg.NodeHeartbeatTTL, now) {
			ids = append(ids, list...)
		}
	}
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.KeyWait)
	defer cancel()
	for sleepContext(ctx, 150*time.Millisecond) {
		n, err := s.repo.CountUnconfirmed(ctx, ids)
		if err != nil || n == 0 {
			return
		}
	}
}

// notifyNoPlaceTx пишет владельцу, что новому устройству не хватило места. Не
// чаще раза в сутки (devices.AdmitTx).
func notifyNoPlaceTx(ctx context.Context, tx pgx.Tx, accountID int64, adm devices.Admission) error {
	name := ""
	if adm.Device != nil {
		name = "\n\nНе подключено: " + adm.Device.Describe()
	}
	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "tg_notification",
		AggregateID:   fmt.Sprintf("%d", accountID),
		Topic:         commonkafka.TopicTgNotifications,
		MessageKey:    fmt.Sprintf("%d", accountID),
		EventType:     "tg.notification",
		Payload: kafkacontracts.TgNotification{
			TelegramID: accountID,
			Message: fmt.Sprintf("📱 Новому устройству не хватило места: заняты все %d из %d.%s\n\n"+
				"Отключите устройство, которым не пользуетесь, или добавьте место. Затем обновите подписку в приложении.",
				adm.Active, adm.Limit, name),
			Buttons: []kafkacontracts.TgInlineButton{kafkacontracts.DevicesButton},
		},
	})
}

// PreviewFeed — подписка так, как её видит первое устройство аккаунта. Для
// проверок на Центре: ничего не меняет и места не занимает.
func (s *Service) PreviewFeed(ctx context.Context, accountID int64, client feedClient) (*SubscriptionFeedResult, error) {
	access, err := s.repo.GetAccessByTelegramID(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if !accessAllowed(access, time.Now().UTC()) {
		return nil, ErrAccessDenied
	}
	accounts, err := s.repo.ListAccountKeys(ctx, []int64{accountID})
	if err != nil {
		return nil, err
	}
	for _, deviceID := range accounts[accountID].Devices {
		feed, cat, err := s.issuedFeed(ctx, access, deviceID)
		if err != nil {
			return nil, err
		}
		if feed != nil {
			return s.renderFeed(ctx, access, feed, cat.endpoints, client)
		}
	}
	return nil, errNoDevices
}
