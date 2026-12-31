// Package merge объединяет права двух аккаунтов одного человека: например,
// подписку из бота и подписку, оформленную на сайте по почте.
//
// Кто кого вправе связать, решает internal/accounts: оба способа входа
// подтверждены кодом. Здесь — можно ли сложить права и как именно.
//
// ПРАВИЛО ВЛАДЕЛЬЦА. Платная подписка действует не больше чем у одного из двух
// — объединяем. У обоих — нельзя: складывать оплаченное друг с другом должен сам
// владелец сервиса.
//
// Что получается:
//   - остаётся платный аккаунт; если платного нет — тот, где срок длиннее;
//   - бесплатные дни второго прибавляются к сроку. Кроме пробных, если пробный
//     период был у обоих: он один на человека, иначе второй аккаунт заводили бы
//     ради семи дней;
//   - начисления, награды за друзей, приглашения, устройства, места под них и
//     журналы переходят к оставшемуся. Приглашение одного другим отменяется;
//   - обе личные ссылки продолжают работать и ведут к общей подписке;
//   - заказы остаются под прежним номером: по нему их знает провайдер, а
//     владелец находится через accounts.merged_into.
//
// Всё — в транзакции, которая погасила код: либо объединено целиком, либо не
// изменилось ничего. Ключи на узлах и учёт трафика переносит vpn-orchestrator по
// событию subscription.merged.
package merge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"

	"github.com/jackc/pgx/v5"
)

const (
	// RefusedBothPaid — платная подписка действует у обоих.
	RefusedBothPaid = "both_paid"
	// RefusedGrace — последнее списание не прошло: исход решит биллинг, и
	// прибавлять к такому сроку нечего и некуда.
	RefusedGrace = "grace"
)

// side — что есть у аккаунта на момент объединения.
type side struct {
	ID        int64         `json:"id"`
	Status    string        `json:"status"`
	Expires   time.Time     `json:"expires"`
	Rev       int64         `json:"access_rev"`
	TrialUsed bool          `json:"trial_used"`
	TrialLeft time.Duration `json:"trial_left_ns"`
	// Paid — платная подписка действует: идёт оплаченный срок, оплата уже
	// получена, но ещё не применена, или карта списывается автоматически.
	Paid bool `json:"paid"`
	// History — когда-нибудь платил.
	History bool `json:"history"`
}

func (s *side) live(now time.Time) bool {
	return (s.Status == "trial" || s.Status == "active") && s.Expires.After(now)
}

func (s *side) left(now time.Time) time.Duration {
	if !s.live(now) {
		return 0
	}
	return s.Expires.Sub(now)
}

// loadTx читает состояние и удерживает подписку до конца транзакции.
func loadTx(ctx context.Context, tx pgx.Tx, accountID int64, now time.Time) (*side, error) {
	s := &side{ID: accountID, Status: "none"}
	var expires, trialUntil *time.Time
	var trialDays int
	var paidTerm bool
	err := tx.QueryRow(ctx, `
		SELECT us.status, us.expires_at, us.access_rev, us.trial_used,
		       (SELECT max(g.effective_until) FROM subscription_grants g
		        WHERE g.telegram_id = us.telegram_id AND g.source = 'trial'),
		       COALESCE((SELECT max(g.duration_days) FROM subscription_grants g
		        WHERE g.telegram_id = us.telegram_id AND g.source = 'trial'), 0),
		       COALESCE((SELECT max(g.effective_until) FROM subscription_grants g
		        WHERE g.telegram_id = us.telegram_id AND g.source = 'paid') > $2, false)
		FROM user_subscriptions us WHERE us.telegram_id = $1
		FOR UPDATE
	`, accountID, now).Scan(&s.Status, &expires, &s.Rev, &s.TrialUsed, &trialUntil, &trialDays, &paidTerm)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("load subscription to merge: %w", err)
	}
	if expires != nil {
		s.Expires = expires.UTC()
	}
	if trialUntil != nil && s.live(now) {
		from := trialUntil.Add(-time.Duration(trialDays) * 24 * time.Hour)
		if left := earlier(*trialUntil, s.Expires).Sub(later(from, now)); left > 0 {
			s.TrialLeft = left
		}
	}

	// Оплаты, которых нет в журнале начислений: полученные до его появления и те,
	// что ещё в пути от биллинга.
	var unposted, recurring bool
	if err := tx.QueryRow(ctx, `
		WITH own AS (SELECT account_id FROM accounts WHERE account_id = $1 OR merged_into = $1),
		paid AS (
			SELECT p.payment_id, p.duration_days, COALESCE(p.paid_at, p.processed_at, p.updated_at) AS at
			FROM payments p
			WHERE p.telegram_id IN (SELECT account_id FROM own) AND p.checkout_type = 'subscription_purchase' AND p.status = 'succeeded'
			UNION ALL
			SELECT c.invoice_id, c.duration_days, c.paid_at
			FROM crypto_invoices c
			WHERE c.telegram_id IN (SELECT account_id FROM own) AND c.paid_at IS NOT NULL
		)
		SELECT EXISTS (SELECT 1 FROM paid) OR EXISTS (SELECT 1 FROM subscription_grants WHERE telegram_id = $1 AND source = 'paid'),
		       EXISTS (
		           SELECT 1 FROM paid
		           WHERE at + make_interval(days => duration_days) > $2
		             AND NOT EXISTS (
		                 SELECT 1 FROM subscription_grants g
		                 WHERE g.source = 'paid' AND g.business_key IN (paid.payment_id, 'crypto:' || paid.payment_id))
		       ),
		       EXISTS (
		           SELECT 1 FROM billing_recurring_profiles
		           WHERE telegram_id = $1 AND auto_renew_enabled AND status IN ('active', 'processing', 'retry', 'grace')
		       )
	`, accountID, now).Scan(&s.History, &unposted, &recurring); err != nil {
		return nil, fmt.Errorf("load payments to merge: %w", err)
	}
	s.Paid = s.live(now) && paidTerm || unposted || recurring || s.Status == "grace"
	return s, nil
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// choose решает, какой аккаунт остаётся.
func choose(current, other *side, now time.Time) (to, from *side) {
	switch {
	case current.Paid != other.Paid:
		if other.Paid {
			return other, current
		}
	case current.left(now) != other.left(now):
		if other.left(now) > current.left(now) {
			return other, current
		}
	case other.History && !current.History:
		return other, current
	}
	return current, other
}

// Accounts объединяет права двух аккаунтов; оба заблокированы вызывающим.
// Реализует accounts.Merger.
func Accounts(ctx context.Context, tx pgx.Tx, current, other *accounts.Account) (*accounts.Merged, error) {
	now := time.Now().UTC()
	// Подписки блокируются в порядке номеров, как и аккаунты.
	sides := map[int64]*side{}
	for _, id := range []int64{min(current.ID, other.ID), max(current.ID, other.ID)} {
		s, err := loadTx(ctx, tx, id, now)
		if err != nil {
			return nil, err
		}
		sides[id] = s
	}
	to, from := choose(sides[current.ID], sides[other.ID], now)
	out := &accounts.Merged{To: to.ID, From: from.ID}
	if to.Paid && from.Paid {
		out.Refusal = RefusedBothPaid
		return out, nil
	}

	carry := from.left(now)
	if to.TrialUsed && from.TrialUsed {
		out.TrialDropped = min(from.TrialLeft, carry)
		carry -= out.TrialDropped
	}
	if to.Status == "grace" && carry > 0 {
		out.Refusal = RefusedGrace
		return out, nil
	}
	out.Added = carry

	rev := max(to.Rev, from.Rev) + 1
	if err := moveTermTx(ctx, tx, to, from, carry, rev, now, out); err != nil {
		return nil, err
	}
	if err := moveHistoryTx(ctx, tx, to.ID, from.ID); err != nil {
		return nil, err
	}
	moved, err := devices.MergeTx(ctx, tx, from.ID, to.ID, now)
	if err != nil {
		return nil, err
	}
	out.Devices, out.Refresh = moved.Moved, moved.SharedClosed
	for _, d := range moved.Displaced {
		out.Displaced = append(out.Displaced, d.Describe())
	}

	details, err := json.Marshal(map[string]any{"to": to, "from": from, "devices": moved.Moved, "displaced": out.Displaced})
	if err != nil {
		return nil, fmt.Errorf("describe merge: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO account_merges (from_account_id, to_account_id, added, trial_dropped, details)
		VALUES ($1, $2, make_interval(secs => $3), make_interval(secs => $4), $5)
	`, from.ID, to.ID, out.Added.Seconds(), out.TrialDropped.Seconds(), details); err != nil {
		return nil, fmt.Errorf("record merge: %w", err)
	}
	return out, publishTx(ctx, tx, out, rev, now)
}

// moveTermTx складывает сроки и закрывает подписку поглощённого.
func moveTermTx(ctx context.Context, tx pgx.Tx, to, from *side, carry time.Duration, rev int64, now time.Time, out *accounts.Merged) error {
	status := to.Status
	expires := to.Expires
	if carry > 0 {
		base := now
		if to.live(now) {
			base = to.Expires
		} else {
			status = from.Status
		}
		expires = base.Add(carry)
		// Пробный доступ и полный складываются в полный: у бонусных дней
		// ограничений пробного периода нет.
		if to.live(now) && (to.Status == "active" || from.Status == "active") {
			status = "active"
		}
	}
	// Права бывают и без строки подписки: оплата получена, но ещё не применена.
	if _, err := tx.Exec(ctx, `
		INSERT INTO user_subscriptions (telegram_id) VALUES ($1), ($2) ON CONFLICT DO NOTHING
	`, to.ID, from.ID); err != nil {
		return fmt.Errorf("prepare merged subscription: %w", err)
	}
	var until *time.Time
	if !expires.IsZero() {
		until = &expires
	}
	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions t
		SET status = $3, expires_at = $4, access_rev = $5,
		    trial_used = t.trial_used OR f.trial_used,
		    started_at = LEAST(t.started_at, f.started_at),
		    current_plan_code = COALESCE(t.current_plan_code, f.current_plan_code),
		    updated_at = now()
		FROM user_subscriptions f
		WHERE t.telegram_id = $1 AND f.telegram_id = $2
	`, to.ID, from.ID, status, until, rev); err != nil {
		return fmt.Errorf("merge subscription: %w", err)
	}
	// Ревизия поглощённого тоже растёт: опоздавшие события о его прежнем доступе
	// ничего не выдадут и не отзовут.
	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET status = 'none', expires_at = NULL, grace_until = NULL, auto_renew_enabled = false,
		    cancel_at_period_end = false, access_rev = $2, updated_at = now()
		WHERE telegram_id = $1
	`, from.ID, rev); err != nil {
		return fmt.Errorf("close merged subscription: %w", err)
	}
	if carry > 0 {
		if _, err := tx.Exec(ctx, `UPDATE subscription_tokens SET expires_at = $2, updated_at = now() WHERE telegram_id = $1`, to.ID, until); err != nil {
			return fmt.Errorf("extend token: %w", err)
		}
		// Следующее списание сдвигается вместе со сроком: иначе карту списали бы
		// раньше, чем закончатся прибавленные дни.
		if _, err := tx.Exec(ctx, `
			UPDATE billing_recurring_profiles
			SET next_charge_at = next_charge_at + make_interval(secs => $2), updated_at = now()
			WHERE telegram_id = $1 AND auto_renew_enabled AND next_charge_at IS NOT NULL
		`, to.ID, carry.Seconds()); err != nil {
			return fmt.Errorf("move next charge: %w", err)
		}
	}
	if status == "trial" || status == "active" {
		out.Until = until
	}
	return nil
}

// moveHistoryTx переносит начисления, награды и приглашения.
func moveHistoryTx(ctx context.Context, tx pgx.Tx, to, from int64) error {
	for _, q := range []string{
		// Начисление с тем же ключом (пробный период, бонус одной кампании) есть
		// у обоих: ключ перенесённого уточняется, запись остаётся.
		`UPDATE subscription_grants g
		 SET telegram_id = $1,
		     business_key = CASE WHEN EXISTS (
		         SELECT 1 FROM subscription_grants o
		         WHERE o.telegram_id = $1 AND o.source = g.source AND o.business_key = g.business_key)
		     THEN g.business_key || ':merged:' || $2::text ELSE g.business_key END
		 WHERE g.telegram_id = $2`,
		`UPDATE referral_reward_grants SET referrer_telegram_id = $1 WHERE referrer_telegram_id = $2`,
		// Человек не приглашает сам себя.
		`DELETE FROM referrals
		 WHERE (referee_telegram_id = $1 AND referrer_telegram_id = $2)
		    OR (referee_telegram_id = $2 AND referrer_telegram_id = $1)`,
		// Первая выдача доступа — самая ранняя из двух.
		`INSERT INTO access_first_issues (account_id, issued_at, source, baseline_bytes)
		 SELECT $1::bigint, issued_at, source, baseline_bytes FROM access_first_issues WHERE account_id = $2::bigint
		 ON CONFLICT (account_id) DO UPDATE SET issued_at = LEAST(access_first_issues.issued_at, EXCLUDED.issued_at)`,
	} {
		if _, err := tx.Exec(ctx, q, to, from); err != nil {
			return fmt.Errorf("move history: %w", err)
		}
	}
	return nil
}

// publishTx сообщает оркестратору и самому человеку.
func publishTx(ctx context.Context, tx pgx.Tx, m *accounts.Merged, rev int64, now time.Time) error {
	key := fmt.Sprintf("%d", m.To)
	event := kafkacontracts.SubscriptionMergedEvent{
		Type: kafkacontracts.SubscriptionEventMerged, TelegramID: m.To, FromTelegramID: m.From, AccessRev: rev, MergedAt: now,
	}
	if err := outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "subscription", AggregateID: key, Topic: commonkafka.TopicSubscriptionEvents, MessageKey: key,
		EventType: string(event.Type), Payload: &event,
	}); err != nil {
		return err
	}
	note := kafkacontracts.TgNotification{
		TelegramID: m.To, Message: Text(m), Buttons: []kafkacontracts.TgInlineButton{kafkacontracts.DevicesButton},
	}
	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "tg_notification", AggregateID: key, Topic: commonkafka.TopicTgNotifications, MessageKey: key,
		EventType: "tg.notification", Payload: note,
	})
}

// Text — сообщение об итоге для бота.
func Text(m *accounts.Merged) string {
	var sb strings.Builder
	sb.WriteString("🔗 Telegram и почта теперь в одном аккаунте House VPN.\n")
	if m.Until != nil {
		fmt.Fprintf(&sb, "\nПодписка действует до %s.", m.Until.Format("02.01.2006"))
	}
	if days := m.AddedDays(); days > 0 {
		fmt.Fprintf(&sb, " Дни второго аккаунта (%d) прибавлены.", days)
	}
	if m.TrialDropped >= 24*time.Hour {
		sb.WriteString("\nПробный период даётся один раз, поэтому его дни не сложились.")
	}
	if len(m.Displaced) > 0 {
		sb.WriteString("\n\nУстройств больше, чем мест. Без доступа остались:\n• " + strings.Join(m.Displaced, "\n• "))
	}
	if m.Refresh {
		sb.WriteString("\n\nОбновите подписку House VPN в приложениях на всех своих устройствах.")
	}
	return sb.String()
}
