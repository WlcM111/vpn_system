package devices

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Merged — что стало с устройствами при объединении аккаунтов.
type Merged struct {
	// Moved — перешло устройств, Displaced — кому не хватило места.
	Moved     int
	Displaced []*Device
	// SharedClosed — прежний общий ключ был у обоих, остался один: на части
	// устройств подписку придётся обновить вручную.
	SharedClosed bool
}

// MergeTx переносит устройства и места аккаунта from к аккаунту to. Вызывающий
// удерживает оба аккаунта и обе подписки.
//
// Телефон, на который добавлены обе ссылки, — одно устройство: остаётся одна
// запись, и место он занимает одно. Если вместе устройств больше, чем мест,
// без места остаются те, которыми дольше не пользовались.
//
// Ключи удалённых записей снимает оркестратор: у ключа без устройства доступа
// нет.
func MergeTx(ctx context.Context, tx pgx.Tx, from, to int64, now time.Time) (*Merged, error) {
	out := &Merged{}
	pairs, err := samePairsTx(ctx, tx, from, to)
	if err != nil {
		return nil, err
	}
	for _, p := range pairs {
		keep, drop := p.to, p.from
		if rank(p.from) > rank(p.to) {
			keep, drop = p.from, p.to
		}
		if p.to.Shared() && p.from.Active() && p.to.Active() {
			// Действует один: остаётся тот, которым пользовались позже.
			out.SharedClosed = true
			if lastTraffic(p.from).After(lastTraffic(p.to)) {
				keep, drop = p.from, p.to
			}
		}
		if _, err := tx.Exec(ctx, `DELETE FROM subscription_devices WHERE id = $1`, drop.ID); err != nil {
			return nil, fmt.Errorf("drop duplicate device: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE subscription_devices
			SET added_at = LEAST(added_at, $2), first_seen_at = LEAST(first_seen_at, $3),
			    last_seen_at = GREATEST(last_seen_at, $4), last_traffic_at = GREATEST(last_traffic_at, $5)
			WHERE id = $1
		`, keep.ID, drop.AddedAt, drop.FirstSeenAt, drop.LastSeenAt, drop.LastTrafficAt); err != nil {
			return nil, fmt.Errorf("join duplicate device: %w", err)
		}
	}

	if err := tx.QueryRow(ctx, `
		WITH moved AS (UPDATE subscription_devices SET account_id = $2 WHERE account_id = $1 RETURNING status)
		SELECT count(*) FROM moved WHERE status = 'active'
	`, from, to).Scan(&out.Moved); err != nil {
		return nil, fmt.Errorf("move devices: %w", err)
	}
	for _, q := range []string{
		`UPDATE subscription_device_places SET account_id = $2, updated_at = now() WHERE account_id = $1`,
		`UPDATE subscription_place_payments SET account_id = $2 WHERE account_id = $1`,
		`UPDATE subscription_device_log SET account_id = $2 WHERE account_id = $1`,
	} {
		if _, err := tx.Exec(ctx, q, from, to); err != nil {
			return nil, fmt.Errorf("move device places: %w", err)
		}
	}
	if err := logTx(ctx, tx, to, 0, "merged", ActorSystem, fmt.Sprintf("account %d, devices %d", from, out.Moved)); err != nil {
		return nil, err
	}
	if !LimitEnabled() {
		return out, nil
	}
	if err := dropTrialDevicesTx(ctx, tx, to, now); err != nil {
		return nil, err
	}

	places, err := LoadPlaces(ctx, tx, to, now)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		UPDATE subscription_devices SET status = 'waiting', status_reason = 'displaced', status_at = $3
		WHERE id IN (
			SELECT id FROM subscription_devices
			WHERE account_id = $1 AND kind = 'app' AND status = 'active'
			ORDER BY GREATEST(last_seen_at, last_traffic_at) DESC, id
			OFFSET $2
		)
		RETURNING `+deviceColumns, to, limitOf(places, now), now)
	if err != nil {
		return nil, fmt.Errorf("fit devices after merge: %w", err)
	}
	if out.Displaced, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Device, error) { return scanDevice(row) }); err != nil {
		return nil, fmt.Errorf("fit devices after merge: %w", err)
	}
	return out, nil
}

// dropTrialDevicesTx закрывает доступ устройствам, которые уже пользовались
// пробным периодом другого аккаунта, если у объединённого идёт пробный.
func dropTrialDevicesTx(ctx context.Context, tx pgx.Tx, accountID int64, now time.Time) error {
	rows, err := tx.Query(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices
		WHERE account_id = $1 AND kind = 'app' AND status = 'active' ORDER BY id
	`, accountID)
	if err != nil {
		return fmt.Errorf("load devices of a trial: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Device, error) { return scanDevice(row) })
	if err != nil {
		return fmt.Errorf("load devices of a trial: %w", err)
	}
	for _, d := range list {
		used, err := trialUsedTx(ctx, tx, accountID, d.hash)
		if err != nil {
			return err
		}
		if used {
			if _, err := setStatusTx(ctx, tx, d.ID, StatusWaiting, ReasonTrialUsed, now); err != nil {
				return err
			}
		}
	}
	// Общий ключ прежней версии выдавался до любого нынешнего пробного периода.
	if _, err := tx.Exec(ctx, `
		UPDATE subscription_devices d SET status = 'retired', status_reason = 'trial_used', status_at = $2
		FROM user_subscriptions s
		WHERE s.telegram_id = $1 AND s.status = 'trial' AND d.account_id = $1 AND d.kind = 'shared' AND d.status = 'active'
		  AND (SELECT count(*) FROM subscription_grants g WHERE g.telegram_id = $1 AND g.source = 'trial') > 1
		  AND d.added_at < (SELECT max(g.granted_at) FROM subscription_grants g WHERE g.telegram_id = $1 AND g.source = 'trial')
	`, accountID, now); err != nil {
		return fmt.Errorf("close shared key of a trial: %w", err)
	}
	return nil
}

// rank — чья запись об одном устройстве важнее: работающая, затем отключённая
// владельцем (его решение остаётся в силе), затем ожидающая места.
func rank(d *Device) int {
	switch d.Status {
	case StatusActive:
		return 3
	case StatusBlocked:
		return 2
	case StatusWaiting:
		return 1
	}
	return 0
}

func lastTraffic(d *Device) time.Time {
	if d.LastTrafficAt == nil {
		return time.Time{}
	}
	return *d.LastTrafficAt
}

type devicePair struct{ from, to *Device }

// samePairsTx — записи об одном и том же устройстве (и общие ключи) у двух
// аккаунтов.
func samePairsTx(ctx context.Context, tx pgx.Tx, from, to int64) ([]devicePair, error) {
	load := func(accountID int64) (map[string]*Device, error) {
		rows, err := tx.Query(ctx, `
			SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 ORDER BY id FOR UPDATE
		`, accountID)
		if err != nil {
			return nil, fmt.Errorf("load devices to merge: %w", err)
		}
		list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Device, error) { return scanDevice(row) })
		if err != nil {
			return nil, fmt.Errorf("load devices to merge: %w", err)
		}
		out := make(map[string]*Device, len(list))
		for _, d := range list {
			out[d.Kind+d.hash] = d
		}
		return out, nil
	}
	theirs, err := load(from)
	if err != nil {
		return nil, err
	}
	ours, err := load(to)
	if err != nil {
		return nil, err
	}
	var out []devicePair
	for key, f := range theirs {
		if t, ok := ours[key]; ok {
			out = append(out, devicePair{from: f, to: t})
		}
	}
	return out, nil
}
