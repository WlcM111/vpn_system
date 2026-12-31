package devices

import (
	"testing"
	"time"
)

var (
	t0    = time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)
	price = Pricing{Minor: 29_00}
)

func in(days float64) time.Time { return t0.Add(time.Duration(days * float64(day))) }

func active(days float64) Subscription { return Subscription{Status: "active", ExpiresAt: in(days)} }

func TestPlanQuote(t *testing.T) {
	for _, c := range []struct {
		name   string
		sub    Subscription
		places []Place
		days   int
		want   []Charge
	}{
		{"мест нет", active(10), nil, 30, nil},
		{"продление заранее", active(10), []Place{{ID: 1, PaidUntil: in(10), Renew: true}}, 30, []Charge{{1, 30, 29_00}}},
		{"год", active(10), []Place{{ID: 1, PaidUntil: in(10), Renew: true}}, 360, []Charge{{1, 360, 348_00}}},
		{"исключённое не входит", active(10), []Place{{ID: 1, PaidUntil: in(10)}, {ID: 2, PaidUntil: in(10), Renew: true}}, 30, []Charge{{2, 30, 29_00}}},
		{"подписка кончилась неделю назад", active(-7), []Place{{ID: 1, PaidUntil: in(-7), Renew: true}}, 30, []Charge{{1, 30, 29_00}}},
		{"кончилась давно", active(-31), []Place{{ID: 1, PaidUntil: in(-31), Renew: true}}, 30, nil},
		// Месяц за друга: место кончается раньше подписки, оплата покрывает и разрыв.
		{"место короче подписки", active(40), []Place{{ID: 1, PaidUntil: in(10), Renew: true}}, 30, []Charge{{1, 60, 58_00}}},
		{"льготный период", Subscription{Status: "grace", ExpiresAt: in(3)}, []Place{{ID: 1, PaidUntil: in(-1), Renew: true}}, 30, []Charge{{1, 30, 29_00}}},
		{"место уже оплачено дальше", active(10), []Place{{ID: 1, PaidUntil: in(40), Renew: true}}, 30, nil},
	} {
		got := price.PlanQuote(c.sub, c.places, c.days, t0)
		var sum int64
		for _, w := range c.want {
			sum += w.Minor
		}
		if len(got.Charges) != len(c.want) || got.Minor != sum {
			t.Errorf("%s: %+v", c.name, got)
			continue
		}
		for i := range c.want {
			if got.Charges[i] != c.want[i] {
				t.Errorf("%s: %+v, want %+v", c.name, got.Charges[i], c.want[i])
			}
		}
	}
}

func TestAddQuote(t *testing.T) {
	full := make([]Place, maxExtra)
	for i := range full {
		full[i] = Place{ID: int64(i + 1), PaidUntil: in(5), Renew: true}
	}
	for _, c := range []struct {
		name    string
		sub     Subscription
		places  []Place
		refusal Refusal
		want    Charge
	}{
		{"до конца месяца", active(20), nil, "", Charge{0, 20, 29_00}},
		{"до конца года", active(360), nil, "", Charge{0, 360, 348_00}},
		{"59 дней", active(59), nil, "", Charge{0, 59, 57_00}},
		{"есть действующее место — нужно ещё одно", active(20), []Place{{ID: 7, PaidUntil: in(20), Renew: true}}, "", Charge{0, 20, 29_00}},
		{"истёкшее место восстанавливается", active(20), []Place{{ID: 7, PaidUntil: in(-2), Renew: true}}, "", Charge{7, 20, 29_00}},
		{"исключённое не восстанавливается", active(20), []Place{{ID: 7, PaidUntil: in(-2)}}, "", Charge{0, 20, 29_00}},
		{"нет подписки", Subscription{Status: "none"}, nil, RefusalNoSubscription, Charge{}},
		{"закончилась", active(-1), nil, RefusalNoSubscription, Charge{}},
		{"пробный период", Subscription{Status: "trial", ExpiresAt: in(3)}, nil, RefusalTrial, Charge{}},
		{"льготный период", Subscription{Status: "grace", ExpiresAt: in(3)}, nil, RefusalGrace, Charge{}},
		{"предел", active(20), full, RefusalMax, Charge{}},
	} {
		got, refusal := price.AddQuote(c.sub, c.places, t0)
		if refusal != c.refusal {
			t.Errorf("%s: refusal %q, want %q", c.name, refusal, c.refusal)
			continue
		}
		if refusal != "" {
			if !got.Empty() {
				t.Errorf("%s: a refusal with a price: %+v", c.name, got)
			}
			continue
		}
		if len(got.Charges) != 1 || got.Charges[0] != c.want || got.Minor != c.want.Minor || !got.Until.Equal(c.sub.ExpiresAt) {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestExtendQuote(t *testing.T) {
	got, refusal := price.ExtendQuote(active(40), []Place{
		{ID: 1, PaidUntil: in(10), Renew: true}, // короче подписки
		{ID: 2, PaidUntil: in(10)},              // исключено владельцем
		{ID: 3, PaidUntil: in(40), Renew: true}, // до конца
		{ID: 4, PaidUntil: in(-1), Renew: true}, // истекло: это «добавить»
	}, t0)
	if refusal != "" || len(got.Charges) != 1 || got.Charges[0] != (Charge{1, 30, 29_00}) {
		t.Errorf("extend: %+v %q", got, refusal)
	}
	if _, refusal := price.ExtendQuote(active(40), []Place{{ID: 3, PaidUntil: in(40), Renew: true}}, t0); refusal != RefusalNothing {
		t.Errorf("nothing to extend: %q", refusal)
	}
}

// Старый дешёвый счёт не должен продлить место вместе с подпиской, которую тем
// временем оплатили на год.
func TestExtendedPaysOnlyForItsDays(t *testing.T) {
	for _, c := range []struct {
		name      string
		paidUntil time.Time
		days      int
		end, want time.Time
	}{
		{"обычное продление", in(10), 30, in(40), in(40)},
		{"подписку успели продлить на год", in(10), 30, in(400), in(40)},
		{"счёт оплачен после окончания", in(-3), 30, in(30), in(30)},
		{"новое место", time.Time{}, 20, in(19.5), in(19.5)},
		{"расхождение меньше суток", in(10), 30, in(40.4), in(40.4)},
		{"место уже оплачено дальше", in(90), 30, in(40), in(120)},
		{"два счёта за одно и то же", in(40), 30, in(40), in(70)},
	} {
		if got := extended(c.paidUntil, c.days, c.end, t0); !got.Equal(c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestLimitCountsOnlyPaidPlaces(t *testing.T) {
	places := []Place{{PaidUntil: in(1), Renew: true}, {PaidUntil: in(1)}, {PaidUntil: in(-1), Renew: true}}
	if got := limitOf(places, t0); got != Included+2 {
		t.Errorf("limit %d", got)
	}
}
