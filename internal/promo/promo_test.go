package promo

import (
	"strings"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// plain заменяет неразрывные пробелы обычными.
func plain(s string) string { return strings.ReplaceAll(s, "\u00a0", " ") }

func TestUntil(t *testing.T) {
	for in, want := range map[string]string{
		"2027-01-04T00:00:00+03:00": "до 3 января включительно",
		"2027-01-03T21:00:00Z":      "до 3 января включительно", // тот же момент
		"2027-01-01T00:00:00+03:00": "до 31 декабря включительно",
		"2027-03-01T00:00:00+03:00": "до 28 февраля включительно",
		"2027-01-03T12:30:00Z":      "до 3 января, 15:30 по Москве",
	} {
		at, err := time.Parse(time.RFC3339, in)
		if err != nil {
			t.Fatal(err)
		}
		if got := plain((&Promo{EndsAt: at}).Until()); got != want {
			t.Errorf("%s: %q, want %q", in, got, want)
		}
	}
}

func TestOfferAndDays(t *testing.T) {
	base := &Promo{monthly: 30, quarterly: 30, semiannual: 30, annual: 30}
	if got := plain(base.Offer()); got != "30 дней в подарок к любой покупке" {
		t.Fatal(got)
	}
	mixed := &Promo{monthly: 90, quarterly: 30, semiannual: 180, annual: 360}
	if got := plain(mixed.Offer()); got != "от 30 до 360 дней в подарок к покупке" {
		t.Fatal(got)
	}
	for plan, want := range map[kafkacontracts.PlanCode]int{
		kafkacontracts.PlanCodeMonthly: 90, kafkacontracts.PlanCodeQuarterly: 30,
		kafkacontracts.PlanCodeSemiannual: 180, kafkacontracts.PlanCodeAnnual: 360, "unknown": 0, "": 0,
	} {
		if got := mixed.Days(plan); got != want {
			t.Errorf("%q: %d, want %d", plan, got, want)
		}
	}
}
