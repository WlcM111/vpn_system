package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Ключи устройств (vpn_device_credentials).
//
// Ключ выписывается на пару (устройство, пул-айтем): у каждого устройства на
// каждом сервере свой UUID и свой email, поэтому одно можно отключить, не задев
// остальные, и по счётчику email видно, каким устройством пользуются.
//
// Прежний общий ключ аккаунта — тоже устройство, только особого вида
// (subscription_devices.kind = 'shared'); его email и UUID остались прежними.
// ============================================================================

// credentialSyncState — ключ вместе с историей его отправки: что ушло узлу
// последним и что узел подтвердил.
type credentialSyncState struct {
	UserCredential

	// DesiredHash — отпечаток профилей последней отправленной команды
	// (см. nodeTarget.Hash). Пусто — команда ещё не отправлялась.
	DesiredHash   string
	LastSentAt    *time.Time
	LastSyncedRev int64
	LastSyncedAt  *time.Time

	// stale — учётка только что создана или изменена: узел её ещё не видел.
	stale bool
}

// credentialKey — ключ устройства на пул-айтеме.
type credentialKey struct {
	DeviceID int64
	ItemKey  string
}

// accountKeys — устройства аккаунта, которым положен доступ, и их ключи.
type accountKeys struct {
	// Devices — в порядке добавления.
	Devices []int64
	Creds   map[credentialKey]*credentialSyncState
}

// server — на каком сервере аккаунт уже находится по этому пул-айтему. Все
// устройства человека живут на одних и тех же серверах.
func (k *accountKeys) server(itemKey string) string {
	for _, id := range k.Devices {
		if c := k.Creds[credentialKey{id, itemKey}]; c != nil && c.Enabled {
			return c.ServerKey
		}
	}
	return ""
}

// issued — ключ устройства выдан ровно там, где нужно.
func (c *credentialSyncState) issued(item PoolItem) bool {
	return c != nil && c.Enabled && c.ServerKey == item.ServerKey && c.NodeID == item.NodeID && c.InboundTag == item.InboundTag
}

const credentialColumns = `c.device_id, c.telegram_id, c.item_key, c.server_key, c.node_id, c.inbound_tag,
	c.email, c.vless_uuid, c.access_rev, c.enabled, c.desired_hash, c.last_sent_at, c.last_synced_rev, c.last_synced_at`

func scanCredential(row pgx.Row) (*credentialSyncState, error) {
	var c credentialSyncState
	if err := row.Scan(&c.DeviceID, &c.TelegramID, &c.ItemKey, &c.ServerKey, &c.NodeID, &c.InboundTag,
		&c.Email, &c.VLESSUUID, &c.AccessRev, &c.Enabled,
		&c.DesiredHash, &c.LastSentAt, &c.LastSyncedRev, &c.LastSyncedAt); err != nil {
		return nil, err
	}
	return &c, nil
}

func collectCredentials(rows pgx.Rows, what string) ([]*credentialSyncState, error) {
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*credentialSyncState, error) { return scanCredential(row) })
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return out, nil
}

// ListAccountKeys возвращает устройства с доступом и их ключи по аккаунтам.
//
// Ключи ищутся по устройству, а не по аккаунту: после объединения устройство
// уже у другого аккаунта, а ключ остаётся его собственным.
func (r *Repository) ListAccountKeys(ctx context.Context, accountIDs []int64) (map[int64]*accountKeys, error) {
	out := make(map[int64]*accountKeys, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = &accountKeys{Creds: make(map[credentialKey]*credentialSyncState)}
	}
	if len(accountIDs) == 0 {
		return out, nil
	}
	rows, err := r.q.Query(ctx, `
		SELECT account_id, id FROM subscription_devices
		WHERE account_id = ANY($1::bigint[]) AND status = 'active'
		ORDER BY account_id, added_at, id
	`, accountIDs)
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	owner := make(map[int64]int64)
	var ids []int64
	for rows.Next() {
		var accountID, deviceID int64
		if err := rows.Scan(&accountID, &deviceID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan device: %w", err)
		}
		out[accountID].Devices = append(out[accountID].Devices, deviceID)
		owner[deviceID] = accountID
		ids = append(ids, deviceID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err = r.q.Query(ctx, `
		SELECT `+credentialColumns+` FROM vpn_device_credentials c WHERE c.device_id = ANY($1::bigint[])
	`, ids)
	if err != nil {
		return nil, fmt.Errorf("list device credentials: %w", err)
	}
	creds, err := collectCredentials(rows, "list device credentials")
	if err != nil {
		return nil, err
	}
	for _, c := range creds {
		out[owner[c.DeviceID]].Creds[credentialKey{c.DeviceID, c.ItemKey}] = c
	}
	return out, nil
}

// EnsureCredentialTx выдаёт устройству ключ на пул-айтеме или переносит
// имеющийся на другой сервер. UUID и email у ключа не меняются: приложение
// человека продолжает работать без обновления подписки.
func (r *Repository) EnsureCredentialTx(ctx context.Context, tx pgx.Tx, accountID, deviceID, accessRev int64, item PoolItem) (*credentialSyncState, error) {
	c, err := scanCredential(tx.QueryRow(ctx, `
		INSERT INTO vpn_device_credentials AS c (
			device_id, item_key, telegram_id, server_key, node_id, inbound_tag, email, vless_uuid, access_rev, enabled
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, true)
		ON CONFLICT (device_id, item_key) DO UPDATE SET
			telegram_id = EXCLUDED.telegram_id,
			server_key = EXCLUDED.server_key,
			node_id = EXCLUDED.node_id,
			inbound_tag = EXCLUDED.inbound_tag,
			access_rev = GREATEST(c.access_rev, EXCLUDED.access_rev),
			enabled = true,
			updated_at = now()
		RETURNING `+credentialColumns,
		deviceID, item.ItemKey, accountID, item.ServerKey, item.NodeID, item.InboundTag,
		deviceEmail(deviceID, item.ItemKey), uuid.NewString(), accessRev))
	if err != nil {
		return nil, fmt.Errorf("ensure credential device=%d item_key=%s: %w", deviceID, item.ItemKey, err)
	}
	return c, nil
}

// deviceEmail — имя ключа в Xray. По нему Xray считает трафик, а сверка узнаёт
// устройство (см. ListStrayNodeKeys).
func deviceEmail(deviceID int64, itemKey string) string {
	clean := strings.NewReplacer("@", "-", "/", "-", " ", "-", ":", "-").Replace(itemKey)
	return "dev-" + strconv.FormatInt(deviceID, 10) + "-" + clean + "@vpn-platform.local"
}

// sentKeys — ключи одного устройства, ушедшие узлу одной командой.
type sentKeys struct {
	DeviceID int64
	ItemKeys []string
	Hash     string
}

// MarkCredentialsSentTx запоминает, какие профили отправлены узлу и какой
// командой: по отпечатку сверка понимает, что повторять команду не нужно, а по
// номеру узнаётся подтверждение.
func (r *Repository) MarkCredentialsSentTx(ctx context.Context, tx pgx.Tx, nodeID, commandID string, keys []sentKeys) error {
	var devices []int64
	var items, hashes []string
	for _, k := range keys {
		for _, item := range k.ItemKeys {
			devices, items, hashes = append(devices, k.DeviceID), append(items, item), append(hashes, k.Hash)
		}
	}
	_, err := tx.Exec(ctx, `
		UPDATE vpn_device_credentials c
		SET desired_hash = s.hash, last_sent_at = now(), last_command_id = $2, updated_at = now()
		FROM unnest($3::bigint[], $4::text[], $5::text[]) AS s (device_id, item_key, hash)
		WHERE c.device_id = s.device_id AND c.item_key = s.item_key AND c.node_id = $1
	`, nodeID, commandID, devices, items, hashes)
	if err != nil {
		return fmt.Errorf("mark credentials sent node=%s: %w", nodeID, err)
	}
	return nil
}

// MarkCredentialsSyncedTx отмечает ключи, которые узел применил по команде
// commandID. Подтверждение команды, которую уже сменила новая, ничего не
// значит. Ключи, перенесённые из прежней таблицы, номера команды не помнят:
// для них достаточно ревизии.
func (r *Repository) MarkCredentialsSyncedTx(ctx context.Context, tx pgx.Tx, nodeID, commandID string, telegramID, accessRev int64) error {
	_, err := tx.Exec(ctx, `
		UPDATE vpn_device_credentials
		SET last_synced_rev = GREATEST(last_synced_rev, $4), last_synced_at = now(), updated_at = now()
		WHERE node_id = $1
		  AND ((last_command_id = $2 AND $2 <> '')
		    OR (last_command_id = '' AND last_sent_at IS NOT NULL AND telegram_id = $3 AND access_rev <= $4))
	`, nodeID, commandID, telegramID, accessRev)
	if err != nil {
		return fmt.Errorf("mark credentials synced tx: %w", err)
	}
	return nil
}

// CountUnconfirmed — сколько ключей из этих команд узлы ещё не подтвердили.
func (r *Repository) CountUnconfirmed(ctx context.Context, commandIDs []string) (int, error) {
	var n int
	if err := r.q.QueryRow(ctx, `
		SELECT count(*) FROM vpn_device_credentials
		WHERE last_command_id = ANY($1::text[]) AND (last_synced_at IS NULL OR last_synced_at < last_sent_at)
	`, commandIDs).Scan(&n); err != nil {
		return 0, fmt.Errorf("count unconfirmed credentials: %w", err)
	}
	return n, nil
}

// DisableAccountCredentialsTx выключает все ключи аккаунта: доступ закончился.
// UUID остаются: после оплаты приложения заработают без обновления подписки.
// Возвращаются и уже выключенные ключи — команду отзыва получит каждый узел,
// где у человека что-то могло остаться.
func (r *Repository) DisableAccountCredentialsTx(ctx context.Context, tx pgx.Tx, accountID, accessRev int64) ([]*credentialSyncState, error) {
	rows, err := tx.Query(ctx, `
		UPDATE vpn_device_credentials c
		SET enabled = false, access_rev = GREATEST(c.access_rev, $2), desired_hash = '', updated_at = now()
		WHERE c.telegram_id = $1
		RETURNING `+credentialColumns, accountID, accessRev)
	if err != nil {
		return nil, fmt.Errorf("disable credentials: %w", err)
	}
	return collectCredentials(rows, "disable credentials")
}

// DisableLostCredentialsTx выключает ключи устройств, у которых доступа больше
// нет, и сразу меняет их UUID: если устройство вернут, прежний ключ — он мог
// быть скопирован — не оживёт. returned — устройство, которое уже вернулось: его
// прежние ключи снимаются так же; 0 — такого нет. Возвращаются ключи, которые
// узел ещё держит.
func (r *Repository) DisableLostCredentialsTx(ctx context.Context, tx pgx.Tx, accountID, accessRev, returned int64) ([]*credentialSyncState, error) {
	rows, err := tx.Query(ctx, `
		WITH lost AS (
			SELECT l.device_id, l.item_key, l.enabled
			FROM vpn_device_credentials l
			WHERE l.telegram_id = $1 AND (l.enabled OR l.last_sent_at IS NOT NULL)
			  AND (l.device_id = $3
			    OR NOT EXISTS (SELECT 1 FROM subscription_devices d WHERE d.id = l.device_id AND d.status = 'active'))
			ORDER BY l.device_id, l.item_key
			FOR UPDATE
		), changed AS (
			UPDATE vpn_device_credentials c
			SET enabled = false, vless_uuid = gen_random_uuid()::text, access_rev = GREATEST(c.access_rev, $2),
			    desired_hash = '', last_sent_at = NULL, last_command_id = '', last_synced_at = NULL, updated_at = now()
			FROM lost
			WHERE c.device_id = lost.device_id AND c.item_key = lost.item_key
			RETURNING `+credentialColumns+`, lost.enabled AS was_enabled
		)
		SELECT `+credentialColumns+` FROM changed c WHERE c.was_enabled ORDER BY c.device_id, c.item_key
	`, accountID, accessRev, returned)
	if err != nil {
		return nil, fmt.Errorf("disable lost credentials: %w", err)
	}
	return collectCredentials(rows, "disable lost credentials")
}

// ListLostDeviceAccounts — аккаунты, у которых включён ключ устройства без
// доступа: событие об отключении не дошло. settle — сколько ждать обычного пути.
func (r *Repository) ListLostDeviceAccounts(ctx context.Context, settle time.Duration, limit int) ([]int64, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT DISTINCT c.telegram_id
		FROM vpn_device_credentials c
		LEFT JOIN subscription_devices d ON d.id = c.device_id
		WHERE c.enabled
		  AND (d.id IS NULL OR (d.status <> 'active' AND d.status_at < now() - $1::interval))
		ORDER BY c.telegram_id
		LIMIT $2
	`, settle.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("list lost devices: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("list lost devices: %w", err)
	}
	return ids, nil
}

// ListNodeCredentialsTx — включённые ключи аккаунта на одном узле.
func (r *Repository) ListNodeCredentialsTx(ctx context.Context, tx pgx.Tx, accountID int64, nodeID string) ([]*credentialSyncState, error) {
	rows, err := tx.Query(ctx, `
		SELECT `+credentialColumns+` FROM vpn_device_credentials c
		WHERE c.telegram_id = $1 AND c.node_id = $2 AND c.enabled
		ORDER BY c.device_id, c.item_key
	`, accountID, nodeID)
	if err != nil {
		return nil, fmt.Errorf("list credentials tg=%d node=%s: %w", accountID, nodeID, err)
	}
	return collectCredentials(rows, "list node credentials")
}

// AccountCredentialsRevTx — последняя ревизия, которую видели узлы.
func (r *Repository) AccountCredentialsRevTx(ctx context.Context, tx pgx.Tx, accountID int64) (int64, error) {
	var rev int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(max(access_rev), 0) FROM vpn_device_credentials WHERE telegram_id = $1
	`, accountID).Scan(&rev); err != nil {
		return 0, fmt.Errorf("get credentials rev tg=%d: %w", accountID, err)
	}
	return rev, nil
}

// EffectiveAccount — действующий аккаунт: права могли перейти при объединении.
func (r *Repository) EffectiveAccount(ctx context.Context, accountID int64) (int64, error) {
	var id int64
	err := r.q.QueryRow(ctx, `SELECT COALESCE(merged_into, account_id) FROM accounts WHERE account_id = $1`, accountID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return accountID, nil
	}
	if err != nil {
		return 0, fmt.Errorf("find effective account: %w", err)
	}
	return id, nil
}

// ImportSharedKeys переносит ключи прежней версии: один общий ключ на человека
// становится «устройством» вида shared. UUID, email, отпечаток и отметки
// отправки сохраняются, поэтому узлам ничего заново не уходит, а приложения
// ничего не замечают.
//
// Вызывается при запуске и перед каждой сверкой: после отката на прежнюю версию
// и возврата в её таблице могут появиться новые люди.
func (r *Repository) ImportSharedKeys(ctx context.Context) (int64, error) {
	var imported int64
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO subscription_devices (account_id, kind, status, status_at, added_at, first_seen_at, last_seen_at, last_traffic_at)
			SELECT c.telegram_id, 'shared', 'active', now(), min(c.created_at), min(c.created_at), min(c.created_at),
			       (SELECT max(t.last_traffic_at) FROM vpn_user_traffic_node t WHERE t.telegram_id = c.telegram_id)
			FROM vpn_user_node_credentials c
			JOIN accounts a ON a.account_id = c.telegram_id AND a.merged_into IS NULL
			WHERE NOT EXISTS (SELECT 1 FROM subscription_devices d WHERE d.account_id = c.telegram_id AND d.kind = 'shared')
			GROUP BY c.telegram_id
			ON CONFLICT DO NOTHING
		`); err != nil {
			return fmt.Errorf("import shared devices: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO vpn_device_credentials (
				device_id, item_key, telegram_id, server_key, node_id, inbound_tag, email, vless_uuid, access_rev, enabled,
				desired_hash, last_sent_at, last_synced_rev, last_synced_at, created_at, updated_at
			)
			SELECT d.id, c.item_key, c.telegram_id, c.server_key, c.node_id, c.inbound_tag, c.email, c.vless_uuid, c.access_rev,
			       c.enabled AND d.status = 'active',
			       c.desired_hash, c.last_sent_at, c.last_synced_rev, c.last_synced_at, c.created_at, now()
			FROM vpn_user_node_credentials c
			JOIN subscription_devices d ON d.account_id = c.telegram_id AND d.kind = 'shared'
			WHERE NOT EXISTS (
				SELECT 1 FROM vpn_device_credentials n WHERE n.device_id = d.id AND n.item_key = c.item_key
			)
			ON CONFLICT DO NOTHING
		`)
		if err != nil {
			return fmt.Errorf("import shared credentials: %w", err)
		}
		imported = tag.RowsAffected()
		return nil
	})
	return imported, err
}
