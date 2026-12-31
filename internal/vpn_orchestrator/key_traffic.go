package vpn_orchestrator

import (
	"context"
	"fmt"
	"strings"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Трафик по ключам.
//
// Узел раз в минуту присылает накопленный счётчик каждого включённого ключа.
// Раньше складывались сами счётчики: исчез ключ (отключили устройство) — сумма
// падала, и трафик человека переставал расти, а расход CDN начинался заново.
// Теперь для каждого ключа хранится последнее показание, а человеку
// прибавляется только прирост. Строки, где ничего не изменилось, не
// переписываются.
//
// Перечень ключей из отчёта (vpn_node_telemetry.listed_keys) — это то, что узел
// держит включённым на самом деле; по нему работает сверка.
// ============================================================================

const (
	// deviceEmailPrefix — с него начинаются ключи устройств (deviceEmail).
	deviceEmailPrefix = "dev-"
	// deviceTrafficStep — точность отметки «когда устройством пользовались».
	deviceTrafficStep = 5 * time.Minute
)

// baseEmail — имя основного ключа: у CDN-учётки к нему добавлен суффикс.
func baseEmail(email string) string {
	at := strings.LastIndex(email, "@")
	if at < 0 {
		return email
	}
	return strings.TrimSuffix(email[:at], cdnEmailSuffix) + email[at:]
}

// SaveNodeTelemetryTx запоминает отчёт узла: насколько он полон и какие ключи в
// нём названы. false — отчёт не новее уже учтённого.
//
// Время из будущего (часы узла спешат) обрезается: иначе старый отчёт долго
// считался бы свежим.
func (r *Repository) SaveNodeTelemetryTx(ctx context.Context, tx pgx.Tx, nodeID string, event *kafkacontracts.VPNNodeTrafficEvent) (bool, error) {
	emails := make([]string, 0, len(event.Items))
	accounts := make([]int64, 0, len(event.Items))
	for _, item := range event.Items {
		if item.Email != "" && item.TelegramID != 0 {
			emails, accounts = append(emails, item.Email), append(accounts, item.TelegramID)
		}
	}
	at := event.CreatedAt
	if at.IsZero() {
		at = time.Now().UTC()
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO vpn_node_telemetry (node_id, reported_at, xray_started_at, hysteria_accounting, listed_keys, listed_accounts)
		VALUES ($1, LEAST($2::timestamptz, now()), $3, $4, $5, $6)
		ON CONFLICT (node_id) DO UPDATE SET
			reported_at = EXCLUDED.reported_at,
			xray_started_at = EXCLUDED.xray_started_at,
			hysteria_accounting = EXCLUDED.hysteria_accounting,
			listed_keys = EXCLUDED.listed_keys,
			listed_accounts = EXCLUDED.listed_accounts,
			updated_at = now()
		WHERE vpn_node_telemetry.reported_at < EXCLUDED.reported_at
		   OR vpn_node_telemetry.listed_keys IS NULL
	`, nodeID, at, event.XrayStartedAt, event.HysteriaAccounting, emails, accounts)
	if err != nil {
		return false, fmt.Errorf("save node telemetry node=%s: %w", nodeID, err)
	}
	return tag.RowsAffected() > 0, nil
}

// keyCounter — последнее показание счётчика ключа.
type keyCounter struct{ uplink, downlink int64 }

func (r *Repository) keyCountersTx(ctx context.Context, tx pgx.Tx, nodeID string) (map[string]keyCounter, error) {
	rows, err := tx.Query(ctx, `SELECT email, uplink, downlink FROM vpn_key_traffic WHERE node_id = $1`, nodeID)
	if err != nil {
		return nil, fmt.Errorf("load key counters node=%s: %w", nodeID, err)
	}
	defer rows.Close()
	out := make(map[string]keyCounter)
	for rows.Next() {
		var email string
		var c keyCounter
		if err := rows.Scan(&email, &c.uplink, &c.downlink); err != nil {
			return nil, fmt.Errorf("scan key counter: %w", err)
		}
		out[email] = c
	}
	return out, rows.Err()
}

// keyOwner — чей это ключ.
type keyOwner struct{ accountID, deviceID int64 }

func (r *Repository) keyOwnersTx(ctx context.Context, tx pgx.Tx, emails []string) (map[string]keyOwner, error) {
	out := make(map[string]keyOwner, len(emails))
	rows, err := tx.Query(ctx, `
		SELECT email, telegram_id, device_id FROM vpn_device_credentials WHERE email = ANY($1::text[])
	`, emails)
	if err != nil {
		return nil, fmt.Errorf("find key owners: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var email string
		var o keyOwner
		if err := rows.Scan(&email, &o.accountID, &o.deviceID); err != nil {
			return nil, fmt.Errorf("scan key owner: %w", err)
		}
		out[email] = o
	}
	return out, rows.Err()
}

// mergedInto — в какой аккаунт перешли права: узел до следующей команды знает
// прежний номер.
func (r *Repository) mergedIntoTx(ctx context.Context, tx pgx.Tx, accountIDs []int64) (map[int64]int64, error) {
	out := make(map[int64]int64)
	if len(accountIDs) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT account_id, merged_into FROM accounts WHERE account_id = ANY($1::bigint[]) AND merged_into IS NOT NULL
	`, accountIDs)
	if err != nil {
		return nil, fmt.Errorf("find merged accounts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var from, into int64
		if err := rows.Scan(&from, &into); err != nil {
			return nil, fmt.Errorf("scan merged account: %w", err)
		}
		out[from] = into
	}
	return out, rows.Err()
}

// nodeTrafficDelta — чем отчёт отличается от предыдущего.
type nodeTrafficDelta struct {
	// Items — приросты вместо показаний: дальше их раскладывает
	// classifyTrafficItems.
	Items []kafkacontracts.VPNNodeTrafficItem
	// Counters — показания, которые изменились.
	Counters []kafkacontracts.VPNNodeTrafficItem
	// Devices — устройства, по ключам которых прошёл трафик.
	Devices []int64
}

// trafficDelta считает приросты.
//
// Показание меньше прежнего — счётчик начался заново (узел переустановлен):
// запоминается новое, прирост нулевой — лучше недосчитать минуту, чем начислить
// трафик дважды. Прежний общий ключ, встреченный впервые, тоже не начисляется:
// его трафик уже учтён, а у ключа устройства до первой встречи был ноль.
func (r *Repository) trafficDeltaTx(ctx context.Context, tx pgx.Tx, nodeID string, items []kafkacontracts.VPNNodeTrafficItem) (*nodeTrafficDelta, error) {
	counters, err := r.keyCountersTx(ctx, tx, nodeID)
	if err != nil {
		return nil, err
	}
	d := &nodeTrafficDelta{Items: make([]kafkacontracts.VPNNodeTrafficItem, 0, len(items))}
	seen := make(map[string]struct{}, len(items))
	var grown []string
	for _, item := range items {
		if item.TelegramID == 0 || item.Email == "" {
			continue
		}
		if _, dup := seen[item.Email]; dup {
			continue
		}
		seen[item.Email] = struct{}{}
		prev, known := counters[item.Email]
		counted := known || strings.HasPrefix(item.Email, deviceEmailPrefix)
		delta := item
		delta.Uplink, delta.Downlink = 0, 0
		if counted {
			delta.Uplink, delta.Downlink = max(0, item.Uplink-prev.uplink), max(0, item.Downlink-prev.downlink)
		}
		d.Items = append(d.Items, delta)
		if !counted || prev != (keyCounter{item.Uplink, item.Downlink}) {
			d.Counters = append(d.Counters, item)
		}
		if delta.Uplink+delta.Downlink > 0 {
			grown = append(grown, baseEmail(item.Email))
		}
	}

	owners := map[string]keyOwner{}
	if len(grown) > 0 {
		if owners, err = r.keyOwnersTx(ctx, tx, grown); err != nil {
			return nil, err
		}
	}
	devices := make(map[int64]struct{})
	unknown := make(map[int64]struct{})
	for i := range d.Items {
		item := &d.Items[i]
		if item.Uplink+item.Downlink > 0 {
			if o, ok := owners[baseEmail(item.Email)]; ok {
				item.TelegramID = o.accountID
				devices[o.deviceID] = struct{}{}
				continue
			}
		}
		if item.Uplink+item.Downlink > 0 || item.LastConnectAt != nil {
			unknown[item.TelegramID] = struct{}{}
		}
	}
	for id := range devices {
		d.Devices = append(d.Devices, id)
	}
	ids := make([]int64, 0, len(unknown))
	for id := range unknown {
		ids = append(ids, id)
	}
	merged, err := r.mergedIntoTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	for i := range d.Items {
		if into, ok := merged[d.Items[i].TelegramID]; ok {
			d.Items[i].TelegramID = into
		}
	}
	return d, nil
}

// touchDevicesTx отмечает, что устройствами пользуются. Занятые строки
// пропускаются: точность отметки — минуты, и ждать её незачем.
func (r *Repository) touchDevicesTx(ctx context.Context, tx pgx.Tx, deviceIDs []int64, at time.Time) error {
	if len(deviceIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		WITH due AS (
			SELECT id FROM subscription_devices
			WHERE id = ANY($1::bigint[]) AND (last_traffic_at IS NULL OR last_traffic_at < $2::timestamptz - $3::interval)
			ORDER BY id
			FOR UPDATE SKIP LOCKED
		)
		UPDATE subscription_devices d SET last_traffic_at = LEAST($2::timestamptz, now()) FROM due WHERE d.id = due.id
	`, deviceIDs, at, deviceTrafficStep.String()); err != nil {
		return fmt.Errorf("touch devices: %w", err)
	}
	return nil
}

func (r *Repository) saveKeyCountersTx(ctx context.Context, tx pgx.Tx, nodeID string, items []kafkacontracts.VPNNodeTrafficItem, at time.Time) error {
	if len(items) == 0 {
		return nil
	}
	emails := make([]string, len(items))
	accounts, up, down := make([]int64, len(items)), make([]int64, len(items)), make([]int64, len(items))
	for i, item := range items {
		emails[i], accounts[i], up[i], down[i] = item.Email, item.TelegramID, item.Uplink, item.Downlink
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO vpn_key_traffic AS k (node_id, email, telegram_id, uplink, downlink, last_traffic_at)
		SELECT $1, i.email, i.telegram_id, i.uplink, i.downlink,
		       CASE WHEN i.uplink + i.downlink > 0 THEN LEAST($6::timestamptz, now()) END
		FROM unnest($2::text[], $3::bigint[], $4::bigint[], $5::bigint[]) AS i (email, telegram_id, uplink, downlink)
		ON CONFLICT (node_id, email) DO UPDATE SET
			telegram_id = EXCLUDED.telegram_id,
			last_traffic_at = CASE
				WHEN EXCLUDED.uplink > k.uplink OR EXCLUDED.downlink > k.downlink THEN EXCLUDED.last_traffic_at
				ELSE k.last_traffic_at END,
			uplink = EXCLUDED.uplink,
			downlink = EXCLUDED.downlink,
			updated_at = now()
	`, nodeID, emails, accounts, up, down, at); err != nil {
		return fmt.Errorf("save key counters node=%s: %w", nodeID, err)
	}
	return nil
}

// addUserTrafficTx прибавляет приросты к трафику людей на узле и возвращает
// накопленный CDN-трафик тех, у кого он вырос: [uplink, downlink].
func (r *Repository) addUserTrafficTx(ctx context.Context, tx pgx.Tx, nodeID string, agg TrafficAggregate, at time.Time) (map[int64][2]int64, error) {
	var ids, up, down, cdnUp, cdnDown []int64
	var connects []*time.Time
	add := func(id int64, connect *time.Time) {
		ids = append(ids, id)
		up, down = append(up, agg.PerUser[id][0]), append(down, agg.PerUser[id][1])
		cdnUp, cdnDown = append(cdnUp, agg.CDNPerUser[id][0]), append(cdnDown, agg.CDNPerUser[id][1])
		connects = append(connects, connect)
	}
	for id, tr := range agg.PerUser {
		connect := nullTime(agg.LastConnect[id])
		if tr[0]+tr[1] > 0 || connect != nil {
			add(id, connect)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO vpn_user_traffic_node AS t (
			telegram_id, node_id, uplink, downlink, cdn_uplink, cdn_downlink, reported_at, last_connect_at, last_traffic_at, updated_at
		)
		SELECT i.telegram_id, $1, i.uplink, i.downlink, i.cdn_uplink, i.cdn_downlink,
		       LEAST($8::timestamptz, now()),
		       -- LEAST пропускает NULL: без CASE «не подключался» стало бы «сейчас».
		       CASE WHEN i.last_connect_at IS NOT NULL THEN LEAST(i.last_connect_at, now()) END,
		       CASE WHEN i.uplink + i.downlink > 0 THEN LEAST($8::timestamptz, now()) END, now()
		FROM unnest($2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[], $6::bigint[], $7::timestamptz[])
		     AS i (telegram_id, uplink, downlink, cdn_uplink, cdn_downlink, last_connect_at)
		ORDER BY i.telegram_id
		ON CONFLICT (telegram_id, node_id) DO UPDATE SET
			uplink = t.uplink + EXCLUDED.uplink,
			downlink = t.downlink + EXCLUDED.downlink,
			cdn_uplink = t.cdn_uplink + EXCLUDED.cdn_uplink,
			cdn_downlink = t.cdn_downlink + EXCLUDED.cdn_downlink,
			reported_at = GREATEST(t.reported_at, EXCLUDED.reported_at),
			last_connect_at = GREATEST(t.last_connect_at, EXCLUDED.last_connect_at),
			last_traffic_at = GREATEST(t.last_traffic_at, EXCLUDED.last_traffic_at),
			updated_at = now()
		WHERE EXCLUDED.uplink + EXCLUDED.downlink > 0
		   OR t.last_connect_at IS NULL OR EXCLUDED.last_connect_at > t.last_connect_at
		RETURNING t.telegram_id, t.cdn_uplink, t.cdn_downlink
	`, nodeID, ids, up, down, cdnUp, cdnDown, connects, at)
	if err != nil {
		return nil, fmt.Errorf("add user traffic node=%s: %w", nodeID, err)
	}
	defer rows.Close()
	out := make(map[int64][2]int64)
	for rows.Next() {
		var id int64
		var total [2]int64
		if err := rows.Scan(&id, &total[0], &total[1]); err != nil {
			return nil, fmt.Errorf("scan user traffic: %w", err)
		}
		if d := agg.CDNPerUser[id]; d[0]+d[1] > 0 {
			out[id] = total
		}
	}
	return out, rows.Err()
}
