//go:build integration

package tg_bot_gateway

import (
	"strings"
	"testing"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Бонус за покупку виден до оплаты и пропадает, когда предлагать его нельзя.
func TestPurchaseBonusIsOfferedBeforePayment(t *testing.T) {
	e := newDBEnv(t)
	const user = int64(9400)
	menu := func() string {
		e.say(user, "u", btnBack)
		e.say(user, "u", btnBuySubscription)
		return e.ft.last(t).Params["text"]
	}
	pick := func(code kafkacontracts.PlanCode) string {
		menu()
		e.say(user, "u", planLabel(code))
		return e.ft.last(t).Params["text"]
	}
	noBonus := func(when string) {
		t.Helper()
		for _, text := range []string{menu(), pick(kafkacontracts.PlanCodeAnnual)} {
			if strings.Contains(text, "🎁") || text == "" {
				t.Fatalf("%s: %q", when, text)
			}
		}
	}
	noBonus("without a promo")

	e.exec(`INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at, monthly_days, quarterly_days, semiannual_days, annual_days)
		VALUES ('newyear-2027', 'Новогодняя акция', '2020-01-01', '2027-01-04 00:00+03', 30, 30, 90, 180)`)
	if got, want := menu(), "🎁 Новогодняя акция: от 30 до 180 дней в подарок к покупке до 3 января включительно. Один бонус на аккаунт.\n\nВыбери действие"; !strings.HasPrefix(strings.ReplaceAll(got, "\u00a0", " "), want) {
		t.Fatalf("menu %q", got)
	}
	if got := pick(kafkacontracts.PlanCodeAnnual); !strings.Contains(got, "\n🎁 По акции добавим ещё 180 дней.\n\nВыберите способ оплаты") {
		t.Fatalf("annual %q", got)
	}
	if got := pick(kafkacontracts.PlanCodeMonthly); !strings.Contains(got, "добавим ещё 30 дней") {
		t.Fatalf("monthly %q", got)
	}

	// Свой бонус уже получен.
	e.exec(`INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until)
		VALUES ($1, 'promo', 'newyear-2027', 30, now(), now() + interval '30 days')`, user)
	noBonus("after the bonus")
	e.exec(`UPDATE purchase_bonuses SET once_per_account = FALSE`)
	if got := menu(); !strings.HasPrefix(got, "🎁") || strings.Contains(got, "Один бонус") {
		t.Fatalf("a bonus for every purchase: %q", got)
	}
	e.exec(`UPDATE purchase_bonuses SET ends_at = now()`)
	noBonus("after the promo")
}
