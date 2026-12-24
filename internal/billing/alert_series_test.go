package billing

import (
	"testing"

	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/prometheus/client_golang/prometheus"
)

// Алерт PaymentWithoutActivation сравнивает приросты счётчиков, поэтому ряд
// успешных оплат обязан появиться при запуске сервиса, а не с первой оплатой.
func TestPaymentSeriesExistsFromStart(t *testing.T) {
	commonmetrics.BillingPaymentsTotal.Reset()
	NewService(nil, nil)

	reg := prometheus.NewRegistry()
	reg.MustRegister(commonmetrics.BillingPaymentsTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || len(families[0].GetMetric()) != 1 {
		t.Fatalf("series: %v, want one", families)
	}
	m := families[0].GetMetric()[0]
	if l := m.GetLabel(); len(l) != 1 || l[0].GetValue() != "succeeded" || m.GetCounter().GetValue() != 0 {
		t.Fatalf("series %v, want succeeded = 0", m)
	}
}
