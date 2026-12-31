package user_subscription

import (
	"reflect"
	"testing"

	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/prometheus/client_golang/prometheus"
)

// Алерт PaymentWithoutActivation сравнивает приросты счётчиков, поэтому ряды
// выданных подписок обязаны появиться при запуске сервиса, а не с первой выдачей.
func TestActivationSeriesExistFromStart(t *testing.T) {
	commonmetrics.SubscriptionActivationsTotal.Reset()
	NewService(nil, "", "")

	reg := prometheus.NewRegistry()
	reg.MustRegister(commonmetrics.SubscriptionActivationsTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			got[labels["source"]+"/"+labels["result"]] = m.GetCounter().GetValue()
		}
	}
	if want := map[string]float64{"initial/applied": 0, "recurring/applied": 0, "places/applied": 0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("series = %v, want %v", got, want)
	}
}
