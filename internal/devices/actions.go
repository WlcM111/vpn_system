package devices

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Действия с устройствами. Каждое меняет только таблицы; ключи на узлах снимает
// и выдаёт vpn-orchestrator по событию subscription.devices_changed, которое
// вызывающий публикует в той же транзакции (PublishChangedTx). Готовые операции
// для бота и сайта — control.go.
// ============================================================================

// DisconnectTx отключает устройство: ключи снимаются, место освобождается для
// другого, цена подписки не меняется. Само устройство вернуться не может.
// Общий ключ отключается так же, но насовсем: его устройства получают свои
// места, когда обновят подписку.
func DisconnectTx(ctx context.Context, tx pgx.Tx, accountID, deviceID int64, actor string, now time.Time) (*Device, error) {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return nil, err
	}
	d, err := scanDevice(tx.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 AND id = $2 FOR UPDATE
	`, accountID, deviceID))
	if err != nil {
		return nil, err
	}
	if d.Status != StatusActive && d.Status != StatusWaiting {
		return d, ErrState
	}
	if d.Active() && !d.Shared() {
		var today int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM subscription_device_log
			WHERE account_id = $1 AND action = 'disconnected' AND at > $2
		`, accountID, now.Add(-day)).Scan(&today); err != nil {
			return nil, fmt.Errorf("count disconnects: %w", err)
		}
		if today >= disconnectsPerDay {
			return d, ErrTooOften
		}
	}
	status := StatusBlocked
	if d.Shared() {
		status = StatusRetired
	}
	wasActive := d.Active()
	if d, err = setStatusTx(ctx, tx, d.ID, status, ReasonOwner, now); err != nil {
		return nil, err
	}
	action := "disconnected"
	if !wasActive {
		action = "refused" // устройство без места: место никому не освободилось
	}
	return d, logTx(ctx, tx, accountID, d.ID, action, actor, "")
}

// RestoreTx возвращает отключённое устройство, если есть место. Ключи у него
// будут новые: приложению нужно обновить подписку.
func RestoreTx(ctx context.Context, tx pgx.Tx, accountID, deviceID int64, actor string, now time.Time) (*Device, error) {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return nil, err
	}
	d, err := scanDevice(tx.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 AND id = $2 AND kind = 'app' FOR UPDATE
	`, accountID, deviceID))
	if err != nil {
		return nil, err
	}
	if d.Status != StatusBlocked {
		return d, ErrState
	}
	places, err := LoadPlaces(ctx, tx, accountID, now)
	if err != nil {
		return nil, err
	}
	var active int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM subscription_devices WHERE account_id = $1 AND kind = 'app' AND status = 'active'
	`, accountID).Scan(&active); err != nil {
		return nil, fmt.Errorf("count devices: %w", err)
	}
	if LimitEnabled() {
		if active >= limitOf(places, now) {
			return d, ErrNoFreePlace
		}
		used, err := trialUsedTx(ctx, tx, accountID, d.hash)
		if err != nil {
			return nil, err
		}
		if used {
			return d, ErrState
		}
	}
	d, err = scanDevice(tx.QueryRow(ctx, `
		UPDATE subscription_devices SET status = 'active', status_reason = '', status_at = $2, added_at = $2
		WHERE id = $1 RETURNING `+deviceColumns, d.ID, now))
	if err != nil {
		return nil, err
	}
	return d, logTx(ctx, tx, accountID, d.ID, "restored", actor, "")
}

// ResetTx снимает доступ со всех устройств — при перевыпуске ссылки. Место
// займут те, кто добавит новую ссылку; отключённые владельцем так и остаются
// отключёнными, а общий ключ больше не действует: им могли поделиться вместе со
// старой ссылкой.
func ResetTx(ctx context.Context, tx pgx.Tx, accountID int64, actor string, now time.Time) error {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE subscription_devices
		SET status = CASE WHEN kind = 'shared' THEN 'retired' ELSE 'waiting' END, status_reason = 'rotated', status_at = $2
		WHERE account_id = $1 AND status = 'active'
	`, accountID, now); err != nil {
		return fmt.Errorf("reset devices: %w", err)
	}
	return logTx(ctx, tx, accountID, 0, "rotated", actor, "")
}

// EnforceTx приводит число устройств к числу мест: место кончилось — последнее
// добавленное устройство остаётся без доступа. Возвращает лишившихся места.
func EnforceTx(ctx context.Context, tx pgx.Tx, accountID int64, now time.Time) ([]*Device, error) {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return nil, err
	}
	places, err := LoadPlaces(ctx, tx, accountID, now)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		UPDATE subscription_devices SET status = 'waiting', status_reason = 'displaced', status_at = $3
		WHERE id IN (
			SELECT id FROM subscription_devices
			WHERE account_id = $1 AND kind = 'app' AND status = 'active'
			ORDER BY added_at, id
			OFFSET $2
		)
		RETURNING `+deviceColumns, accountID, limitOf(places, now), now)
	if err != nil {
		return nil, fmt.Errorf("enforce device limit: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Device, error) { return scanDevice(row) })
	if err != nil {
		return nil, fmt.Errorf("enforce device limit: %w", err)
	}
	for _, d := range out {
		if err := logTx(ctx, tx, accountID, d.ID, "displaced", ActorSystem, ""); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func setStatusTx(ctx context.Context, tx pgx.Tx, deviceID int64, status Status, reason string, now time.Time) (*Device, error) {
	return scanDevice(tx.QueryRow(ctx, `
		UPDATE subscription_devices SET status = $2, status_reason = $3, status_at = $4
		WHERE id = $1 RETURNING `+deviceColumns, deviceID, string(status), reason, now))
}

// ---------------------------------------------------------------------------
// Регулярная работа (user-subscription, device_worker.go).
// ---------------------------------------------------------------------------

// OverLimit — аккаунты, у которых устройств больше, чем мест.
func OverLimit(ctx context.Context, q Querier, now time.Time, limit int) ([]int64, error) {
	rows, err := q.Query(ctx, `
		SELECT d.account_id
		FROM subscription_devices d
		WHERE d.kind = 'app' AND d.status = 'active'
		GROUP BY d.account_id
		HAVING count(*) > $1 + (
			SELECT count(*) FROM subscription_device_places p
			WHERE p.account_id = d.account_id AND p.paid_until > $2
		)
		ORDER BY d.account_id
		LIMIT $3
	`, Included, now, limit)
	if err != nil {
		return nil, fmt.Errorf("find accounts over the device limit: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("find accounts over the device limit: %w", err)
	}
	return ids, nil
}

// SharedNoticesTx находит аккаунты, где общим ключом ещё пользуются, а до его
// отключения осталось не больше days суток, и отмечает их: напоминание с этим
// сроком уйдёт один раз.
func SharedNoticesTx(ctx context.Context, tx pgx.Tx, now time.Time, days, limit int) ([]int64, error) {
	policy, err := LoadPolicy(ctx, tx)
	if err != nil {
		return nil, err
	}
	left := policy.SharedUntil.Sub(now)
	if left <= 0 || left > time.Duration(days)*day {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO subscription_device_log (account_id, device_id, action, actor, details)
		SELECT d.account_id, d.id, $1, 'system', ''
		FROM subscription_devices d
		JOIN user_subscriptions s ON s.telegram_id = d.account_id AND s.status IN ('trial', 'active', 'grace')
		WHERE d.kind = 'shared' AND d.status = 'active' AND d.last_traffic_at > $2
		  AND NOT EXISTS (
			SELECT 1 FROM subscription_device_log l
			WHERE l.account_id = d.account_id AND l.action = $1 AND l.at > $3
		  )
		ORDER BY d.account_id
		LIMIT $4
		RETURNING account_id
	`, fmt.Sprintf("shared_notice_%d", days), now.Add(-3*day), policy.SharedUntil.Add(-renewWindow), limit)
	if err != nil {
		return nil, fmt.Errorf("find shared key owners: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("find shared key owners: %w", err)
	}
	return ids, nil
}

// RetireSharedTx отключает общие ключи, когда переходный срок вышел. Возвращает
// аккаунты, у которых ключ отключён этим проходом.
func RetireSharedTx(ctx context.Context, tx pgx.Tx, now time.Time, limit int) ([]int64, error) {
	rows, err := tx.Query(ctx, `
		UPDATE subscription_devices SET status = 'retired', status_reason = 'deadline', status_at = $1
		WHERE id IN (
			SELECT d.id FROM subscription_devices d
			WHERE d.kind = 'shared' AND d.status = 'active'
			  AND (SELECT shared_until FROM subscription_device_policy WHERE id = 1) <= $1
			ORDER BY d.id LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		RETURNING account_id
	`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("retire shared keys: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("retire shared keys: %w", err)
	}
	return ids, nil
}

// CleanupTx удаляет устройства, которым ни разу не хватило места и которые
// больше не приходят, и старый журнал.
func CleanupTx(ctx context.Context, tx pgx.Tx, now time.Time) error {
	for _, q := range []struct {
		sql string
		age time.Duration
	}{
		{`DELETE FROM subscription_devices WHERE added_at IS NULL AND status = 'waiting' AND last_seen_at < $1`, 7 * day},
		{`DELETE FROM subscription_device_log WHERE at < $1`, 180 * day},
	} {
		if _, err := tx.Exec(ctx, q.sql, now.Add(-q.age)); err != nil {
			return fmt.Errorf("clean up devices: %w", err)
		}
	}
	return nil
}

// IsUserError — отказ, который нужно объяснить человеку, а не сбой.
func IsUserError(err error) bool {
	return errors.Is(err, ErrNotFound) || errors.Is(err, ErrState) || errors.Is(err, ErrNoFreePlace) ||
		errors.Is(err, ErrTooOften) || errors.Is(err, ErrNoPlace)
}
