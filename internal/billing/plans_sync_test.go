package billing

import (
	"testing"

	"vpn-platform/internal/billing/platega"
	"vpn-platform/internal/plans"
)

// Бот и сайт показывают тариф из internal/plans, а счёт выставляет billing.
// Цена и срок обязаны совпадать — и по умолчанию, и при изменении окружения.
func TestShownPlansMatchBillingPlans(t *testing.T) {
	for _, env := range []map[string]string{
		{"PLAN_MONTHLY_PRICE_RUB": "", "PLAN_QUARTERLY_PRICE_RUB": "", "PLAN_SEMIANNUAL_PRICE_RUB": "", "PLAN_ANNUAL_PRICE_RUB": ""},
		{"PLAN_MONTHLY_PRICE_RUB": "101", "PLAN_QUARTERLY_PRICE_RUB": "202", "PLAN_SEMIANNUAL_PRICE_RUB": "303", "PLAN_ANNUAL_PRICE_RUB": "404"},
	} {
		for k, v := range env {
			t.Setenv(k, v)
		}
		svc := NewService(nil, nil)
		if len(svc.plans) != len(plans.All()) {
			t.Fatalf("billing sells %d plans, %d are shown", len(svc.plans), len(plans.All()))
		}
		for _, p := range plans.All() {
			b, ok := svc.plans[p.Code]
			charged, errA := platega.ParseDecimalMinor(b.AmountValue)
			shown, errB := platega.ParseDecimalMinor(p.PriceRUB)
			if !ok || b.DurationDays != p.Days || errA != nil || errB != nil || charged != shown {
				t.Errorf("%s: billing %+v, shown %+v", p.Code, b, p)
			}
		}
	}
}
