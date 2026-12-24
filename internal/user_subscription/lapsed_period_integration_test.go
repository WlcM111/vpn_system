//go:build integration

package user_subscription

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Закончившийся период: закрывает его только тот, кто публикует событие для
// узлов, и человек узнаёт об этом ровно один раз.
//
//   go test -tags=integration ./internal/user_subscription/ -run Lapsed
// ============================================================================

const (
	testSweepMargin = time.Minute
	testRenewMargin = 7 * 24 * time.Hour
)

type periodState struct {
	status                       string
	accessRev                    int64
	autoRenew, cancelAtPeriodEnd bool
	suspended                    int      // событий закрытия для оркестратора
	messages                     []string // уведомлений пользователю
}

func readPeriodState(t *testing.T, pool *pgxpool.Pool, telegramID int64) periodState {
	t.Helper()
	ctx := context.Background()
	var s periodState
	if err := pool.QueryRow(ctx, `
		SELECT status, access_rev, auto_renew_enabled, cancel_at_period_end
		FROM user_subscriptions WHERE telegram_id = $1`, telegramID).
		Scan(&s.status, &s.accessRev, &s.autoRenew, &s.cancelAtPeriodEnd); err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprint(telegramID)
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM event_outbox
		WHERE event_type = 'subscription.suspended' AND message_key = $1`, key).Scan(&s.suspended); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `
		SELECT payload FROM event_outbox
		WHERE topic = 'tg.notifications' AND message_key = $1 ORDER BY id`, key)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var n kafkacontracts.TgNotification
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatal(err)
		}
		s.messages = append(s.messages, n.Message)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return s
}

func countMessages(messages []string, part string) int {
	n := 0
	for _, m := range messages {
		if strings.Contains(m, part) {
			n++
		}
	}
	return n
}

// Любая кнопка бота сразу после окончания показывает подписку закончившейся,
// но не закрывает её: иначе закрытие прошло бы без события, sweep-воркер такую
// строку больше не увидел бы, и ключ на узлах остался бы рабочим.
func TestLapsedPeriodIsNotClosedByReading(t *testing.T) {
	pool := setupSubscriptionDB(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")

	actions := []struct {
		name string
		run  func(tg int64) error
	}{
		{"статус", func(tg int64) error {
			return svc.HandleGetStatus(ctx, &kafkacontracts.GetStatusCommand{TelegramID: tg})
		}},
		{"ссылка", func(tg int64) error {
			return svc.HandleGetLinks(ctx, &kafkacontracts.GetLinksCommand{TelegramID: tg})
		}},
		{"отмена", func(tg int64) error {
			return svc.HandleCancel(ctx, &kafkacontracts.CancelSubscriptionCommand{TelegramID: tg})
		}},
		{"пробный повторно", func(tg int64) error {
			return svc.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: tg})
		}},
		{"новая ссылка", func(tg int64) error {
			return svc.HandleRotateToken(ctx, &kafkacontracts.RotateTokenCommand{TelegramID: tg})
		}},
	}
	tg := int64(600)
	for _, status := range []string{"trial", "active", "grace"} {
		for _, action := range actions {
			tg++
			name := status + "/" + action.name
			seedSubscription(t, pool, svc, tg, status, "monthly_30d", "", -2*time.Minute, -2*time.Minute)
			before := readPeriodState(t, pool, tg)

			if err := action.run(tg); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			after := readPeriodState(t, pool, tg)
			if after.status != before.status || after.accessRev != before.accessRev || after.suspended != 0 {
				t.Fatalf("%s: подписка изменилась без события: было %+v, стало %+v", name, before, after)
			}
			if len(after.messages) != 1 || strings.Contains(after.messages[0], "Действует до") {
				t.Fatalf("%s: ответ показывает доступ, которого уже нет: %q", name, after.messages)
			}

			if err := svc.SweepExpiredSubscriptions(ctx, testSweepMargin, testRenewMargin, 100); err != nil {
				t.Fatal(err)
			}
			closed := readPeriodState(t, pool, tg)
			if closed.status != "expired" || closed.suspended != 1 || closed.accessRev != before.accessRev+1 {
				t.Fatalf("%s: воркер не закрыл подписку с событием: %+v", name, closed)
			}
		}
	}
}

// Об окончании человек узнаёт ровно один раз — кто бы ни успел первым:
// sweep-воркер или воркер напоминаний.
func TestLapsedPeriodNotifiesExactlyOnce(t *testing.T) {
	pool := setupSubscriptionDB(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	sweep := func() {
		t.Helper()
		if err := svc.SweepExpiredSubscriptions(ctx, testSweepMargin, testRenewMargin, 100); err != nil {
			t.Fatal(err)
		}
	}
	remind := func() {
		t.Helper()
		if err := svc.processExpirationReminders(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Закрывает воркер окончания: пробный и обычная подписка.
	seedSubscription(t, pool, svc, 701, "trial", TrialPlanCode, "", -5*time.Minute, 0)
	seedSubscription(t, pool, svc, 702, "active", "monthly_30d", "pay-702", -5*time.Minute, 0)
	// Льготный период: об окончании пишет биллинг.
	seedSubscription(t, pool, svc, 703, "grace", "monthly_30d", "pay-703", -72*time.Hour, -5*time.Minute)
	sweep()
	sweep()
	remind()
	if s := readPeriodState(t, pool, 701); s.status != "expired" || len(s.messages) != 1 ||
		countMessages(s.messages, "*пробный период* закончился") != 1 {
		t.Fatalf("пробный: %+v", s)
	}
	if s := readPeriodState(t, pool, 702); s.status != "expired" || len(s.messages) != 1 ||
		countMessages(s.messages, "подписка закончилась") != 1 {
		t.Fatalf("подписка: %+v", s)
	}
	if s := readPeriodState(t, pool, 703); s.status != "expired" || len(s.messages) != 0 || s.suspended != 1 {
		t.Fatalf("льготный период: %+v", s)
	}

	// Первым написал воркер напоминаний — закрытие молчит.
	seedSubscription(t, pool, svc, 704, "trial", TrialPlanCode, "", -5*time.Minute, 0)
	remind()
	sweep()
	if s := readPeriodState(t, pool, 704); s.status != "expired" || s.suspended != 1 ||
		len(s.messages) != 1 || countMessages(s.messages, "*пробный период* закончился") != 1 {
		t.Fatalf("после напоминания: %+v", s)
	}

	// Тот же человек оплатил, и новый период тоже закончился — пишем снова.
	activatePaid(t, svc, 704, "pay-704", 30)
	if _, err := pool.Exec(ctx, `UPDATE user_subscriptions SET expires_at = now() - interval '5 minutes' WHERE telegram_id = 704`); err != nil {
		t.Fatal(err)
	}
	sweep()
	if s := readPeriodState(t, pool, 704); countMessages(s.messages, "подписка закончилась") != 1 || s.suspended != 2 {
		t.Fatalf("второй период: %+v", s)
	}
}

// Пока воркер напоминаний идёт по списку, человек мог продлить подписку:
// сообщение «закончилась» ему не уходит.
func TestLapsedReminderIsRecheckedBeforeSending(t *testing.T) {
	pool := setupSubscriptionDB(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")

	seedSubscription(t, pool, svc, 711, "active", "monthly_30d", "", -5*time.Minute, 0)
	candidates, err := svc.repo.FindReminderCandidates(ctx)
	if err != nil || len(candidates) != 1 {
		t.Fatalf("candidates = %v, err = %v", candidates, err)
	}
	activatePaid(t, svc, 711, "pay-711", 30)
	sent, err := svc.sendReminder(ctx, 711)
	if err != nil || sent {
		t.Fatalf("sent = %v, err = %v: напоминание ушло после оплаты", sent, err)
	}
	if s := readPeriodState(t, pool, 711); countMessages(s.messages, "закончил") != 0 {
		t.Fatalf("сообщения: %q", s.messages)
	}
}

// Новый период не наследует настройки закончившегося: иначе после оплаты без
// автопродления прежний флаг дал бы неделю лишнего доступа (sweep ждёт биллинг
// 7 дней). У действующей подписки такая оплата автопродление не выключает.
func TestLapsedPeriodSettingsAreNotInherited(t *testing.T) {
	pool := setupSubscriptionDB(t, "billing-service")
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	withAutoRenew := func(tg int64, expiresIn time.Duration) {
		t.Helper()
		seedSubscription(t, pool, svc, tg, "active", "monthly_30d", "", expiresIn, 0)
		if _, err := pool.Exec(ctx, `UPDATE user_subscriptions SET auto_renew_enabled = true WHERE telegram_id = $1`, tg); err != nil {
			t.Fatal(err)
		}
	}

	withAutoRenew(721, -time.Hour)
	activatePaid(t, svc, 721, "pay-721", 30)
	if s := readPeriodState(t, pool, 721); s.status != "active" || s.autoRenew || !s.cancelAtPeriodEnd {
		t.Fatalf("оплата после окончания: %+v", s)
	}

	withAutoRenew(722, time.Hour)
	activatePaid(t, svc, 722, "pay-722", 30)
	if s := readPeriodState(t, pool, 722); s.status != "active" || !s.autoRenew || s.cancelAtPeriodEnd {
		t.Fatalf("оплата до окончания: %+v", s)
	}

	withAutoRenew(723, -time.Hour)
	if err := svc.HandleGrantBonus(ctx, bonusCommand(723, "c-723")); err != nil {
		t.Fatal(err)
	}
	if s := readPeriodState(t, pool, 723); s.status != "active" || s.autoRenew || !s.cancelAtPeriodEnd {
		t.Fatalf("бонус после окончания: %+v", s)
	}
}

// Бесплатный месяц за приглашение после закончившегося пробного — обычный
// доступ, а не продолжение пробного (тот ограничен одним сервером).
func TestLapsedTrialReferralRewardGivesFullAccess(t *testing.T) {
	pool := setupSubscriptionDB(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")

	for _, c := range []struct {
		tg        int64
		expiresIn time.Duration
		want      string
	}{
		{731, -10 * time.Minute, "active"}, // пробный закончился
		{732, time.Hour, "trial"},          // пробный ещё идёт — продлевается как есть
	} {
		seedSubscription(t, pool, svc, c.tg, "trial", TrialPlanCode, "", c.expiresIn, 0)
		if _, err := pool.Exec(ctx, `
			INSERT INTO referrals (referee_telegram_id, referrer_telegram_id, status, converted_at)
			VALUES ($1, $2, 'converted', now())`, c.tg+1000, c.tg); err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleReferralRedeem(ctx, &kafkacontracts.ReferralRedeemCommand{TelegramID: c.tg}); err != nil {
			t.Fatal(err)
		}
		status, expires := subscriptionState(t, pool, c.tg)
		if status != c.want || time.Until(expires) < 29*24*time.Hour {
			t.Fatalf("%d: %s до %v, ожидался %s ещё на 30 дней", c.tg, status, expires, c.want)
		}
	}
}

// Массовое окончание: бонусная кампания даёт сотням людей один и тот же срок.
// Каждый закрывается один раз, с событием для узлов и одним сообщением.
func TestLapsedPeriodMassExpiry(t *testing.T) {
	pool := setupSubscriptionDB(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	const users = 350
	if _, err := pool.Exec(ctx, `
		INSERT INTO telegram_users (telegram_id) SELECT 900000 + g FROM generate_series(1, $1::int) g`, users); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO user_subscriptions (telegram_id, status, country_code, trial_used, expires_at)
		SELECT 900000 + g, CASE WHEN g % 12 = 0 THEN 'trial' ELSE 'active' END, 'LT', true, now() - interval '5 minutes'
		FROM generate_series(1, $1::int) g`, users); err != nil {
		t.Fatal(err)
	}

	passes := 0
	for {
		passes++
		if err := svc.SweepExpiredSubscriptions(ctx, testSweepMargin, testRenewMargin, 200); err != nil {
			t.Fatal(err)
		}
		var open int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_subscriptions WHERE status <> 'expired'`).Scan(&open); err != nil {
			t.Fatal(err)
		}
		if open == 0 {
			break
		}
		if passes > 3 {
			t.Fatalf("после %d проходов открыто %d", passes, open)
		}
	}
	if passes != 2 {
		t.Fatalf("проходов %d, ожидалось 2 (по 200)", passes)
	}
	if err := svc.processExpirationReminders(ctx); err != nil {
		t.Fatal(err)
	}
	var events, eventUsers, messages, messageUsers int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE event_type = 'subscription.suspended'),
		       count(DISTINCT message_key) FILTER (WHERE event_type = 'subscription.suspended'),
		       count(*) FILTER (WHERE topic = 'tg.notifications'),
		       count(DISTINCT message_key) FILTER (WHERE topic = 'tg.notifications')
		FROM event_outbox`).Scan(&events, &eventUsers, &messages, &messageUsers); err != nil {
		t.Fatal(err)
	}
	if events != users || eventUsers != users || messages != users || messageUsers != users {
		t.Fatalf("событий %d (людей %d), сообщений %d (людей %d), ожидалось по %d",
			events, eventUsers, messages, messageUsers, users)
	}
}
