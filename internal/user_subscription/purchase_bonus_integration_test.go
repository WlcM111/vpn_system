//go:build integration

package user_subscription

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Бонус за покупку: дни акции прибавляются к оплаченным в той же транзакции.
//
//   go test -tags=integration ./internal/user_subscription/ -run PurchaseBonus
// ============================================================================

const day = 24 * time.Hour

// openBonus открывает акцию; from и to — отступы от текущего момента. days — дни
// для тарифов на 30, 90, 180 и 360 дней.
func openBonus(t *testing.T, pool *pgxpool.Pool, campaign string, from, to time.Duration, days [4]int, once bool) {
	t.Helper()
	now := time.Now().UTC()
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at,
		                              monthly_days, quarterly_days, semiannual_days, annual_days, once_per_account)
		VALUES ($1, 'Новогодняя акция', $2, $3, $4, $5, $6, $7, $8)`,
		campaign, now.Add(from), now.Add(to), days[0], days[1], days[2], days[3], once); err != nil {
		t.Fatal(err)
	}
}

func purchase(id int64, plan kafkacontracts.PlanCode, days int, payment string, ordered, paid time.Duration) *kafkacontracts.BillingPaymentSucceededEvent {
	now := time.Now().UTC()
	return &kafkacontracts.BillingPaymentSucceededEvent{
		Type: kafkacontracts.BillingEventPaymentSucceeded, CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription,
		ChargeSource: kafkacontracts.BillingChargeSourceInitial, TelegramID: id, OrderID: "o-" + payment, PaymentID: payment,
		PlanCode: plan, DurationDays: days, AmountValue: "89.00", Currency: "RUB",
		PaidAt: now.Add(paid), OrderedAt: now.Add(ordered),
	}
}

// bonusState — оставшийся срок в днях и число бонусов.
func bonusState(t *testing.T, pool *pgxpool.Pool, id int64) (left float64, bonuses int) {
	t.Helper()
	var tokenMatches bool
	if err := pool.QueryRow(context.Background(), `
		SELECT extract(epoch FROM us.expires_at - now()) / 86400,
		       (SELECT count(*) FROM subscription_grants g WHERE g.telegram_id = us.telegram_id AND g.source = 'promo'),
		       st.expires_at = us.expires_at
		FROM user_subscriptions us JOIN subscription_tokens st USING (telegram_id)
		WHERE us.telegram_id = $1`, id).Scan(&left, &bonuses, &tokenMatches); err != nil {
		t.Fatal(err)
	}
	if !tokenMatches {
		t.Fatalf("user %d: the link expires at a different time than the subscription", id)
	}
	return left, bonuses
}

func wantBonus(t *testing.T, pool *pgxpool.Pool, what string, id int64, days float64, bonuses int) {
	t.Helper()
	left, n := bonusState(t, pool, id)
	if left < days-0.01 || left > days+0.01 || n != bonuses {
		t.Errorf("%s: %.2f days and %d bonuses, want %.0f and %d", what, left, n, days, bonuses)
	}
}

type plan struct {
	code kafkacontracts.PlanCode
	days int
}

var allPlans = []plan{
	{kafkacontracts.PlanCodeMonthly, 30}, {kafkacontracts.PlanCodeQuarterly, 90},
	{kafkacontracts.PlanCodeSemiannual, 180}, {kafkacontracts.PlanCodeAnnual, 360},
}

func TestPurchaseBonusPerPlan(t *testing.T) {
	ctx := context.Background()
	for name, terms := range map[string][4]int{
		"base": {30, 30, 30, 30}, "own bonus for every plan": {360, 180, 90, 30},
	} {
		t.Run(name, func(t *testing.T) {
			pool := setupSubscriptionDB(t)
			svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
			openBonus(t, pool, "newyear-2027", -time.Hour, 5*day, terms, true)
			for i, p := range allPlans {
				id := int64(700 + i)
				event := purchase(id, p.code, p.days, fmt.Sprintf("pay-%d", i), -time.Minute, 0)
				for range 3 { // повторная доставка Kafka
					if err := svc.HandleBillingPaymentSucceeded(ctx, event); err != nil {
						t.Fatal(err)
					}
				}
				wantBonus(t, pool, string(p.code), id, float64(p.days+terms[i]), 1)

				// Бонус продолжает оплаченный срок, событие несёт итоговый.
				var joined bool
				var events int
				var message string
				if err := pool.QueryRow(ctx, `
					SELECT (SELECT g.effective_from = p.effective_until AND g.duration_days = $2 AND g.business_key = 'newyear-2027'
					        FROM subscription_grants g, subscription_grants p
					        WHERE g.telegram_id = $1 AND g.source = 'promo' AND p.telegram_id = $1 AND p.source = 'paid'),
					       (SELECT count(*) FROM event_outbox o JOIN user_subscriptions us ON us.telegram_id = $1
					        WHERE o.event_type = 'subscription.activated' AND (o.payload->>'telegram_id')::bigint = $1
					          AND (o.payload->>'active_until')::timestamptz = us.expires_at),
					       (SELECT payload->>'message' FROM event_outbox
					        WHERE topic = 'tg.notifications' AND (payload->>'telegram_id')::bigint = $1
					          AND payload->>'message' LIKE '%Оплата прошла%')`, id, terms[i]).Scan(&joined, &events, &message); err != nil {
					t.Fatal(err)
				}
				if !joined || events != 1 {
					t.Fatalf("%s: joined=%t events=%d", p.code, joined, events)
				}
				if want := fmt.Sprintf("🎁 Новогодняя акция: +%d дней.", terms[i]); !strings.Contains(message, want) ||
					!strings.Contains(message, fmt.Sprintf("Осталось: *%d дней*", p.days+terms[i])) {
					t.Fatalf("%s: message %q", p.code, message)
				}
			}
		})
	}
}

func TestPurchaseBonusOncePerAccount(t *testing.T) {
	ctx := context.Background()
	pool := setupSubscriptionDB(t)
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	buy := func(id int64, payment string) {
		t.Helper()
		if err := svc.HandleBillingPaymentSucceeded(ctx, purchase(id, kafkacontracts.PlanCodeMonthly, 30, payment, -time.Minute, 0)); err != nil {
			t.Fatal(err)
		}
	}
	base := [4]int{30, 30, 30, 30}

	// Действующая подписка: оставшиеся дни, оплата и бонус складываются.
	seedSubscription(t, pool, svc, 710, "active", "monthly_30d", "", 10*day, 0)
	openBonus(t, pool, "newyear-2027", -time.Hour, 5*day, base, true)
	buy(710, "p1")
	wantBonus(t, pool, "renewal", 710, 70, 1)
	buy(710, "p2")
	wantBonus(t, pool, "second purchase", 710, 100, 1)

	// Условия поменялись, акция та же: второго бонуса нет.
	if _, err := pool.Exec(ctx, `UPDATE purchase_bonuses SET ends_at = now()`); err != nil {
		t.Fatal(err)
	}
	openBonus(t, pool, "newyear-2027", time.Second, 5*day, [4]int{90, 90, 90, 90}, true)
	time.Sleep(1100 * time.Millisecond)
	buy(710, "p3")
	wantBonus(t, pool, "same campaign, new terms", 710, 130, 1)
	// Другой человек получает по лучшим из условий: старые действовали 15 минут назад.
	buy(711, "p4")
	wantBonus(t, pool, "new terms", 711, 120, 1)

	// Новая акция — новый бонус, и он за каждую покупку.
	if _, err := pool.Exec(ctx, `DELETE FROM purchase_bonuses`); err != nil {
		t.Fatal(err)
	}
	openBonus(t, pool, "spring", -time.Hour, day, base, false)
	buy(710, "p5")
	buy(710, "p5")
	buy(710, "p6")
	wantBonus(t, pool, "every purchase", 710, 130+60+60, 3)
}

// Условия выбираются по времени заказа и оплаты.
func TestPurchaseBonusPeriod(t *testing.T) {
	ctx := context.Background()
	for i, c := range []struct {
		what          string
		ordered, paid time.Duration
		noOrder       bool
		want          int
	}{
		{"before the promo", -10 * day, -9 * day, false, 0},
		{"ordered before, paid during", -4*day - time.Hour, -3 * day, false, 1},
		{"during", -2 * day, -2 * day, false, 1},
		{"ordered during, paid after", -25 * time.Hour, -time.Hour, false, 1},
		{"page was opened during, ordered after", -24*time.Hour + 10*time.Minute, -time.Hour, false, 1},
		{"after", -24*time.Hour + 20*time.Minute, -time.Hour, false, 0},
		{"event of the previous billing version, during", 0, -2 * day, true, 1},
		{"event of the previous billing version, after", 0, 0, true, 0},
	} {
		t.Run(c.what, func(t *testing.T) {
			pool := setupSubscriptionDB(t)
			svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
			openBonus(t, pool, "past", -4*day, -1*day, [4]int{30, 30, 30, 30}, true)
			event := purchase(int64(720+i), kafkacontracts.PlanCodeMonthly, 30, "p", c.ordered, c.paid)
			if c.noOrder {
				event.OrderedAt = time.Time{}
			}
			if err := svc.HandleBillingPaymentSucceeded(ctx, event); err != nil {
				t.Fatal(err)
			}
			wantBonus(t, pool, c.what, event.TelegramID, float64(30+30*c.want), c.want)
		})
	}
}

// Две оплаты одного аккаунта одновременно: обе засчитаны, бонус один.
func TestPurchaseBonusParallelPayments(t *testing.T) {
	ctx := context.Background()
	pool := setupSubscriptionDB(t)
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	openBonus(t, pool, "newyear-2027", -time.Hour, day, [4]int{30, 30, 30, 30}, true)
	const web = int64(1)<<52 + 1 // аккаунт сайта
	if _, err := pool.Exec(ctx, `INSERT INTO accounts (account_id, email, email_key) VALUES ($1, 'a@example.com', 'a@example.com')`, web); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			event := purchase(web, kafkacontracts.PlanCodeQuarterly, 90, fmt.Sprintf("p%d", i%3), -time.Minute, 0)
			event.ChargeSource = kafkacontracts.BillingChargeSourceRecurring
			if err := svc.HandleBillingPaymentSucceeded(ctx, event); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	wantBonus(t, pool, "parallel", web, 3*90+30, 1)
}

// Правила, которые держит сама база.
func TestPurchaseBonusTermsAreValidated(t *testing.T) {
	ctx := context.Background()
	pool := setupSubscriptionDB(t)
	openBonus(t, pool, "newyear-2027", 0, day, [4]int{30, 90, 180, 360}, true)
	insert := func(campaign, title, from, to string, days int) error {
		_, err := pool.Exec(ctx, `
			INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at, monthly_days, quarterly_days, semiannual_days, annual_days)
			VALUES ($1, $2, now() + $3::interval, now() + $4::interval, $5, 30, 30, 30)`, campaign, title, from, to, days)
		return err
	}
	for what, err := range map[string]error{
		"overlapping period": insert("other", "Акция", "1 hour", "2 days", 30),
		"another number":     insert("other", "Акция", "2 days", "3 days", 45),
		"zero days":          insert("other", "Акция", "2 days", "3 days", 0),
		"backwards":          insert("other", "Акция", "3 days", "2 days", 30),
		"markup in title":    insert("other", "Акция *", "2 days", "3 days", 30),
		"brackets in title":  insert("other", "[Акция](x)", "2 days", "3 days", 30),
		"spaces in title":    insert("other", " Акция", "2 days", "3 days", 30),
		"line break":         insert("other", "Акция\nещё", "2 days", "3 days", 30),
		"empty title":        insert("other", "", "2 days", "3 days", 30),
		"bad campaign":       insert("Other:1", "Акция", "2 days", "3 days", 30),
	} {
		if err == nil {
			t.Errorf("%s is accepted", what)
		}
	}
	if err := insert("other-1", "Весна — 2027!", "2 days", "3 days", 90); err != nil {
		t.Fatalf("valid terms: %v", err)
	}
}
