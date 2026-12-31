package devices

import (
	"testing"
	"time"
)

func TestCost(t *testing.T) {
	p := Pricing{Minor: 29_00}
	for _, c := range []struct {
		days float64
		want int64
	}{
		{0.5, 29_00}, {1, 29_00}, {29.9, 29_00}, {30, 29_00},
		{30.4, 29_00}, // часы сверх месяца цену не меняют
		{45, 44_00},   // 43,5 → 44
		{59, 57_00},   // «два месяца без дня» — не за один месяц
		{60, 58_00}, {90, 87_00}, {180, 174_00}, {360, 348_00},
	} {
		d := time.Duration(c.days * float64(day))
		if got := p.Cost(d); got != c.want {
			t.Errorf("%v days: %d, want %d", c.days, got, c.want)
		}
	}
	p.PerPayment = true
	if got := p.Cost(360 * day); got != 29_00 {
		t.Errorf("once per payment: %d", got)
	}
}

// Срок не бывает дешевле, чем два его куска, купленные подряд, больше чем на
// округление: делить покупку на части невыгодно.
func TestCostCannotBeSplit(t *testing.T) {
	p := Pricing{Minor: 29_00}
	for a := 1; a <= 400; a += 7 {
		for b := 1; b <= 400; b += 11 {
			whole := p.Cost(time.Duration(a+b) * day)
			parts := p.Cost(time.Duration(a)*day) + p.Cost(time.Duration(b)*day)
			if parts < whole-1_00 {
				t.Fatalf("%d+%d days: parts %d are cheaper than the whole %d", a, b, parts, whole)
			}
		}
	}
}

func TestLoadPricing(t *testing.T) {
	for _, c := range []struct {
		price, billing string
		want           Pricing
		bad            bool
	}{
		{"", "", Pricing{Minor: 29_00}, false},
		{"49", "monthly", Pricing{Minor: 49_00}, false},
		{"49.00", "once", Pricing{Minor: 49_00, PerPayment: true}, false},
		{"0", "", Pricing{}, true},
		{"29.50", "", Pricing{}, true},
		{"-5", "", Pricing{}, true},
		{"", "weekly", Pricing{}, true},
	} {
		t.Setenv("EXTRA_DEVICE_PRICE_RUB", c.price)
		t.Setenv("EXTRA_DEVICE_BILLING", c.billing)
		got, err := LoadPricing()
		if (err != nil) != c.bad || (!c.bad && got != c.want) {
			t.Errorf("%q %q: %+v %v", c.price, c.billing, got, err)
		}
	}
}

func TestDaysCovered(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want int
	}{{time.Hour, 1}, {day, 1}, {day + time.Second, 2}, {30 * day, 30}, {30*day - time.Minute, 30}} {
		if got := daysCovered(c.d); got != c.want {
			t.Errorf("%v: %d, want %d", c.d, got, c.want)
		}
	}
}
