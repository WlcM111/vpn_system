package devices

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// Included — сколько устройств входит в любой тариф и пробный период.
	Included = 5
	// maxExtra — потолок мест сверх тарифа: дальше это уже не личная подписка.
	maxExtra = 45

	day = 24 * time.Hour
	// Period — за этот срок берётся цена места.
	Period = 30 * day
	// renewWindow — сколько после окончания место ещё ждёт оплаты вместе с
	// тарифом: человек, вернувшийся через неделю, получает прежние условия.
	renewWindow = 30 * day
	// alignment — расхождение сроков, которое считается совпадением.
	alignment = day
)

// Pricing — цена места под устройство сверх тарифа.
type Pricing struct {
	// Minor — копейки за Period.
	Minor int64
	// PerPayment — цена берётся один раз за оплату, каким бы ни был её срок
	// (EXTRA_DEVICE_BILLING=once). По умолчанию — за каждые 30 дней.
	PerPayment bool
}

// DefaultPricing — 29 ₽ за каждые 30 дней.
var DefaultPricing = Pricing{Minor: 29_00}

// LoadPricing читает EXTRA_DEVICE_PRICE_RUB (по умолчанию 29) и
// EXTRA_DEVICE_BILLING (monthly или once).
func LoadPricing() (Pricing, error) {
	p := DefaultPricing
	if raw := strings.TrimSpace(os.Getenv("EXTRA_DEVICE_PRICE_RUB")); raw != "" {
		rub, err := strconv.Atoi(strings.TrimSuffix(raw, ".00"))
		if err != nil || rub < 1 || rub > 10_000 {
			return p, fmt.Errorf("EXTRA_DEVICE_PRICE_RUB must be a whole number of rubles from 1 to 10000")
		}
		p.Minor = int64(rub) * 100
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("EXTRA_DEVICE_BILLING"))) {
	case "", "monthly":
	case "once":
		p.PerPayment = true
	default:
		return p, fmt.Errorf("EXTRA_DEVICE_BILLING must be monthly or once")
	}
	return p, nil
}

// Rate — цена места словами: «29 ₽ за 30 дней».
func (p Pricing) Rate() string {
	if p.PerPayment {
		return fmt.Sprintf("%d ₽ к каждой оплате", p.Minor/100)
	}
	return fmt.Sprintf("%d ₽ за 30 дней", p.Minor/100)
}

// Cost — цена одного места на срок d, в копейках. До 30 дней — полная цена,
// дальше — пропорционально сроку, с округлением до рубля: если считать целыми
// месяцами, два месяца без дня продавались бы за один.
func (p Pricing) Cost(d time.Duration) int64 {
	if p.PerPayment || d <= Period {
		return p.Minor
	}
	// В минутах: произведение не переполнится и для срока в сотню лет.
	minor := p.Minor * int64(d/time.Minute) / int64(Period/time.Minute)
	return (minor + 50) / 100 * 100
}

// daysCovered — сколько суток нужно оплатить, чтобы место дожило до конца срока d.
func daysCovered(d time.Duration) int {
	return int((d + day - 1) / day)
}
