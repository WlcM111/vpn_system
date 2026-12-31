package nudges

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Nudge — запись user_nudges.
type Nudge struct {
	ID        int64
	AccountID int64
	Kind      Kind
	Status    string
	UpdatedAt time.Time
}

// ScheduleFirstAccessTx запоминает первую выдачу доступа и планирует помощь с
// подключением. Вызывается в транзакции каждой выдачи; срабатывает один раз за
// всё время аккаунта.
func ScheduleFirstAccessTx(ctx context.Context, tx pgx.Tx, accountID int64, source string, at time.Time) error {
	tag, err := tx.Exec(ctx, `
		INSERT INTO access_first_issues (account_id, issued_at, source, baseline_bytes)
		SELECT $1::bigint, $2, $3,
		       COALESCE((SELECT SUM(uplink + downlink) FROM vpn_user_traffic_node WHERE telegram_id = $1::bigint), 0)
		ON CONFLICT (account_id) DO NOTHING
	`, accountID, at, source)
	if err != nil {
		return fmt.Errorf("record first access: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	return scheduleTx(ctx, tx, accountID, NoTraffic, "first_access", at)
}

// ScheduleTrialTx планирует подсказки 3-го и 5-го дня пробного периода.
// Привязка — к записи журнала начислений: у другого триала была бы своя.
func ScheduleTrialTx(ctx context.Context, tx pgx.Tx, accountID, grantID int64, at time.Time) error {
	ref := fmt.Sprintf("trial:%d", grantID)
	for _, kind := range []Kind{TrialDay3, TrialDay5} {
		if err := scheduleTx(ctx, tx, accountID, kind, ref, at); err != nil {
			return err
		}
	}
	return nil
}

func scheduleTx(ctx context.Context, tx pgx.Tx, accountID int64, kind Kind, ref string, anchor time.Time) error {
	due, expires := Schedule(kind, anchor)
	_, err := tx.Exec(ctx, `
		INSERT INTO user_nudges (account_id, kind, ref_key, anchor_at, due_at, expires_at, next_check_at)
		VALUES ($1, $2, $3, $4, $5, $6, $5)
		ON CONFLICT (account_id, kind, ref_key) DO NOTHING
	`, accountID, string(kind), ref, anchor, due, expires)
	if err != nil {
		return fmt.Errorf("schedule nudge %s: %w", kind, err)
	}
	return nil
}

// ClaimDueTx захватывает сообщения, которым пора. SKIP LOCKED: параллельные
// обработчики берут разные строки.
func ClaimDueTx(ctx context.Context, tx pgx.Tx, now time.Time, limit int) ([]Nudge, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, account_id, kind, status, updated_at
		FROM user_nudges
		WHERE status = 'scheduled' AND next_check_at <= $1
		ORDER BY next_check_at, id
		LIMIT $2
		FOR UPDATE SKIP LOCKED
	`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("claim due nudges: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Nudge, error) {
		var n Nudge
		var kind string
		err := row.Scan(&n.ID, &n.AccountID, &kind, &n.Status, &n.UpdatedAt)
		n.Kind = Kind(kind)
		return n, err
	})
}

// LockTx читает сообщение под блокировкой. nil — записи нет.
func LockTx(ctx context.Context, tx pgx.Tx, id int64) (*Nudge, error) {
	var n Nudge
	var kind string
	err := tx.QueryRow(ctx, `
		SELECT id, account_id, kind, status, updated_at FROM user_nudges WHERE id = $1 FOR UPDATE
	`, id).Scan(&n.ID, &n.AccountID, &kind, &n.Status, &n.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock nudge: %w", err)
	}
	n.Kind = Kind(kind)
	return &n, nil
}

// LoadFactsTx собирает всё, что нужно для решения.
func LoadFactsTx(ctx context.Context, tx pgx.Tx, id int64) (*Facts, error) {
	var (
		f         Facts
		accountID int64
		kind      string
		until     *time.Time
	)
	err := tx.QueryRow(ctx, `
		SELECT n.account_id, n.kind, n.anchor_at, n.due_at, n.expires_at,
		       COALESCE(a.telegram_id, 0), a.bot_blocked_at IS NOT NULL, a.tips_enabled, a.merged_into IS NOT NULL,
		       COALESCE(us.status, 'none'),
		       CASE WHEN us.status = 'grace' THEN us.grace_until ELSE us.expires_at END,
		       COALESCE((SELECT SUM(t.uplink + t.downlink) FROM vpn_user_traffic_node t WHERE t.telegram_id = n.account_id), 0)
		           - COALESCE((SELECT f.baseline_bytes FROM access_first_issues f WHERE f.account_id = n.account_id), 0),
		       EXISTS (SELECT 1 FROM vpn_user_traffic_node t
		               WHERE t.telegram_id = n.account_id AND t.last_connect_at >= n.anchor_at),
		       NOT EXISTS (SELECT 1 FROM subscription_devices d
		                   WHERE d.account_id = n.account_id AND d.added_at IS NOT NULL)
		FROM user_nudges n
		JOIN accounts a ON a.account_id = n.account_id
		LEFT JOIN user_subscriptions us ON us.telegram_id = n.account_id
		WHERE n.id = $1
	`, id).Scan(&accountID, &kind, &f.AnchorAt, &f.DueAt, &f.ExpiresAt,
		&f.TelegramID, &f.BotBlocked, &f.TipsEnabled, &f.Merged,
		&f.Status, &until, &f.TrafficBytes, &f.Connected, &f.NoDevice)
	if err != nil {
		return nil, fmt.Errorf("load nudge facts: %w", err)
	}
	f.Kind = Kind(kind)
	if until != nil {
		f.AccessUntil = *until
	}
	if f.Kind != NoTraffic {
		return &f, nil
	}

	// Каждый узел, на котором у человека есть включённый ключ: он мог
	// подключиться к любому. Узел отчитался о человеке, только если назвал все
	// его ключи. Отдельный сервер Hysteria2 (inbound_tag пуст) статистики в Xray
	// не оставляет.
	rows, err := tx.Query(ctx, `
		SELECT CASE WHEN bool_and(COALESCE(c.email = ANY(nt.listed_keys), false))
		            THEN max(nt.reported_at) ELSE 'epoch'::timestamptz END,
		       COALESCE(max(nt.xray_started_at), 'epoch'::timestamptz),
		       NOT COALESCE(bool_or(nt.hysteria_accounting), false) AND bool_or(EXISTS (
		           SELECT 1 FROM vpn_hysteria_endpoints h
		           WHERE h.server_key = c.server_key AND h.enabled AND btrim(h.inbound_tag) = ''))
		FROM vpn_device_credentials c
		LEFT JOIN vpn_node_telemetry nt ON nt.node_id = c.node_id
		WHERE c.telegram_id = $1 AND c.enabled
		GROUP BY c.node_id
		ORDER BY c.node_id
	`, accountID)
	if err != nil {
		return nil, fmt.Errorf("load node telemetry: %w", err)
	}
	epoch := time.Unix(0, 0)
	f.Nodes, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Node, error) {
		var n Node
		err := row.Scan(&n.ReportedAt, &n.XrayStartedAt, &n.UntrackedHysteria)
		if n.ReportedAt.Equal(epoch) {
			n.ReportedAt = time.Time{}
		}
		if n.XrayStartedAt.Equal(epoch) {
			n.XrayStartedAt = time.Time{}
		}
		return n, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan node telemetry: %w", err)
	}
	return &f, nil
}

// PostponeTx возвращает сообщение в расписание.
func PostponeTx(ctx context.Context, tx pgx.Tx, id int64, reason string, next time.Time) error {
	return setTx(ctx, tx, id, `status = 'scheduled', reason = $2, next_check_at = $3, checks = checks + 1`, reason, next)
}

// SkipTx закрывает сообщение без отправки.
func SkipTx(ctx context.Context, tx pgx.Tx, id int64, reason string) error {
	return setTx(ctx, tx, id, `status = 'skipped', reason = $2`, reason)
}

// QueueTx отмечает, что сообщение передано боту.
func QueueTx(ctx context.Context, tx pgx.Tx, id int64) error {
	return setTx(ctx, tx, id, `status = 'queued', reason = ''`)
}

// StartSendingTx отмечает начало отправки. С этого момента повтор запрещён,
// пока результат не станет известен.
func StartSendingTx(ctx context.Context, tx pgx.Tx, id int64) error {
	return setTx(ctx, tx, id, `status = 'sending', reason = ''`)
}

func setTx(ctx context.Context, tx pgx.Tx, id int64, set string, args ...any) error {
	_, err := tx.Exec(ctx, `UPDATE user_nudges SET `+set+`, updated_at = now() WHERE id = $1`, append([]any{id}, args...)...)
	if err != nil {
		return fmt.Errorf("update nudge %d: %w", id, err)
	}
	return nil
}

// MarkSent, MarkUncertain и MarkRejected записывают результат отправки.
func MarkSent(ctx context.Context, pool *pgxpool.Pool, id, messageID int64) error {
	return finish(ctx, pool, `
		UPDATE user_nudges SET status = 'sent', reason = '', message_id = $2, sent_at = now(), updated_at = now()
		WHERE id = $1 AND status = 'sending'`, id, messageID)
}

func MarkUncertain(ctx context.Context, pool *pgxpool.Pool, id int64, reason string) error {
	return finish(ctx, pool, `
		UPDATE user_nudges SET status = 'uncertain', reason = $2, updated_at = now()
		WHERE id = $1 AND status = 'sending'`, id, reason)
}

func MarkRejected(ctx context.Context, pool *pgxpool.Pool, id int64, reason string) error {
	return finish(ctx, pool, `
		UPDATE user_nudges SET status = 'skipped', reason = $2, updated_at = now()
		WHERE id = $1 AND status = 'sending'`, id, reason)
}

// RetryLater возвращает в расписание сообщение, которое Telegram точно не
// принял (ограничение частоты).
func RetryLater(ctx context.Context, pool *pgxpool.Pool, id int64, reason string, next time.Time) error {
	return finish(ctx, pool, `
		UPDATE user_nudges SET status = 'scheduled', reason = $2, next_check_at = $3, updated_at = now()
		WHERE id = $1 AND status = 'sending'`, id, reason, next)
}

func finish(ctx context.Context, pool *pgxpool.Pool, q string, args ...any) error {
	if _, err := pool.Exec(ctx, q, args...); err != nil {
		return fmt.Errorf("finish nudge: %w", err)
	}
	return nil
}

// CloseAbandoned закрывает строки, результат которых уже никто не запишет:
// отправка началась и оборвалась вместе с процессом (исход неизвестен, повтора
// не будет) либо сообщение не дошло до бота, а его окно закончилось.
func CloseAbandoned(ctx context.Context, pool *pgxpool.Pool, now time.Time) error {
	_, err := pool.Exec(ctx, `
		UPDATE user_nudges
		SET status = CASE WHEN status = 'sending' THEN 'uncertain' ELSE 'skipped' END,
		    reason = CASE WHEN status = 'sending' THEN 'interrupted' ELSE 'window_passed' END,
		    updated_at = now()
		WHERE (status = 'sending' AND updated_at < $1::timestamptz - interval '10 minutes')
		   OR (status = 'queued' AND expires_at <= $1::timestamptz)
	`, now)
	if err != nil {
		return fmt.Errorf("close abandoned nudges: %w", err)
	}
	return nil
}
