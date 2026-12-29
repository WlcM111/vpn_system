// Package plans — тарифы для показа в боте и на сайте. Цена и срок здесь
// информационные: счёт billing выставляет по своему тарифу, а интерфейсы
// передают ему только код (совпадение держит billing/plans_sync_test.go).
package plans

import (
	"os"
	"strings"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Plan — тариф. PriceRUB — целые рубли строкой, как в PLAN_*_PRICE_RUB.
type Plan struct {
	Code     kafkacontracts.PlanCode `json:"code"`
	Title    string                  `json:"title"`
	Days     int                     `json:"days"`
	PriceRUB string                  `json:"price_rub"`
}

// All возвращает тарифы в порядке показа. Цены берутся из окружения, чтобы
// менять их без пересборки.
func All() []Plan {
	return []Plan{
		{kafkacontracts.PlanCodeMonthly, "Подписка 30 дней", 30, price("PLAN_MONTHLY_PRICE_RUB", "89")},
		{kafkacontracts.PlanCodeQuarterly, "Подписка 90 дней", 90, price("PLAN_QUARTERLY_PRICE_RUB", "249")},
		{kafkacontracts.PlanCodeSemiannual, "Подписка 180 дней", 180, price("PLAN_SEMIANNUAL_PRICE_RUB", "439")},
		{kafkacontracts.PlanCodeAnnual, "Подписка 360 дней", 360, price("PLAN_ANNUAL_PRICE_RUB", "799")},
	}
}

// Find ищет тариф по коду.
func Find(code string) (Plan, bool) {
	for _, p := range All() {
		if string(p.Code) == code {
			return p, true
		}
	}
	return Plan{}, false
}

func price(envKey, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		return strings.TrimSuffix(v, ".00")
	}
	return fallback
}
