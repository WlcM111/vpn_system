package devices

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// hiddenAfter — отключённое устройство, которое давно не приходит, из списка
// пропадает: возвращать там нечего.
const hiddenAfter = 30 * day

// View — всё, что показывают бот и сайт в разделе «Устройства».
type View struct {
	// Enforced — предел действует.
	Enforced bool
	Sub      Subscription
	Live     bool
	Now      time.Time
	Limit    int
	// Active — занимают места, в порядке добавления. Waiting — без места.
	// Blocked — отключены владельцем.
	Active, Waiting, Blocked []*Device
	// Shared — прежний общий ключ, если он ещё работает, и до какого дня.
	Shared      *Device
	SharedUntil time.Time
	// Places — места сверх тарифа, оплаченные сейчас.
	Places []Place
	// Add — цена ещё одного места; AddRefusal — почему его не купить.
	Add        Quote
	AddRefusal Refusal
	// Extend — цена продления мест, которые кончаются раньше подписки.
	Extend Quote
	places []Place
}

// Free — свободных мест.
func (v *View) Free() int { return max(0, v.Limit-len(v.Active)) }

// Renewing — сколько мест войдёт в следующую оплату, Leaving — сколько
// оплаченных в неё не войдёт.
func (v *View) Renewing() int {
	n := 0
	for _, p := range v.places {
		if p.Renew {
			n++
		}
	}
	return n
}

func (v *View) Leaving() int {
	n := 0
	for _, p := range v.Places {
		if !p.Renew {
			n++
		}
	}
	return n
}

// Plan — доплата за места при оплате тарифа на days дней.
func (v *View) Plan(p Pricing, days int) Quote { return p.PlanQuote(v.Sub, v.places, days, v.Now) }

// Load собирает раздел «Устройства» аккаунта.
func Load(ctx context.Context, q Querier, p Pricing, accountID int64, now time.Time) (*View, error) {
	sub, err := LoadSubscription(ctx, q, accountID)
	if err != nil {
		return nil, err
	}
	v := &View{Enforced: LimitEnabled(), Sub: sub, Live: sub.Live(now), Now: now}
	if v.places, err = LoadPlaces(ctx, q, accountID, now); err != nil {
		return nil, err
	}
	for _, pl := range v.places {
		if pl.PaidUntil.After(now) {
			v.Places = append(v.Places, pl)
		}
	}
	v.Limit = limitOf(v.places, now)
	v.Add, v.AddRefusal = p.AddQuote(sub, v.places, now)
	v.Extend, _ = p.ExtendQuote(sub, v.places, now)
	if !v.Enforced {
		v.Add, v.AddRefusal, v.Extend = Quote{}, RefusalOff, Quote{}
	}

	policy, err := LoadPolicy(ctx, q)
	if err != nil {
		return nil, err
	}
	v.SharedUntil = policy.SharedUntil
	rows, err := q.Query(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices
		WHERE account_id = $1 AND (status <> 'blocked' OR last_seen_at > $2 OR status_at > $2)
		ORDER BY added_at NULLS LAST, id
	`, accountID, now.Add(-hiddenAfter))
	if err != nil {
		return nil, fmt.Errorf("load devices: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Device, error) { return scanDevice(row) })
	if err != nil {
		return nil, fmt.Errorf("load devices: %w", err)
	}
	for _, d := range list {
		switch {
		case d.Shared():
			if d.Active() && (policy.SharedUntil.After(now) || !v.Enforced) {
				v.Shared = d
			}
		case d.Status == StatusActive:
			v.Active = append(v.Active, d)
		case d.Status == StatusWaiting:
			v.Waiting = append(v.Waiting, d)
		case d.Status == StatusBlocked:
			v.Blocked = append(v.Blocked, d)
		}
	}
	return v, nil
}

// Name — чем устройство отличается для человека: модель, а без неё система.
func (d *Device) Name() string {
	switch {
	case d.Shared():
		return "Устройства со старой ссылкой"
	case d.Model != "":
		return modelName(d.Model)
	case d.OS != "":
		return d.OS
	case d.App != "":
		return d.App
	}
	return "Устройство"
}

// Phone — телефон или планшет. Неизвестная система — тоже: так чаще.
func (d *Device) Phone() bool {
	switch d.OS {
	case "Windows", "macOS", "Linux":
		return false
	}
	return true
}

// Details — система и приложение: «iOS 18.2 · Happ 3.18.3».
func (d *Device) Details() string {
	join := func(name, version string) string { return strings.TrimSpace(name + " " + version) }
	var parts []string
	for _, s := range []string{join(d.OS, d.OSVersion), join(d.App, d.AppVersion)} {
		if s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, " · ")
}

// Describe — «iPhone 15 Pro (iOS 18.2 · Happ 3.18.3)».
func (d *Device) Describe() string {
	if details := d.Details(); details != "" && details != d.Name() {
		return d.Name() + " (" + details + ")"
	}
	return d.Name()
}

// Code — короткий код, по которому различаются одинаковые телефоны.
func (d *Device) Code() string {
	if len(d.hash) < 4 {
		return ""
	}
	return strings.ToUpper(d.hash[:4])
}

// LastUsed — когда устройством пользовались: трафик, а пока его не было —
// обновление подписки.
func (d *Device) LastUsed() time.Time {
	if d.LastTrafficAt != nil && d.LastTrafficAt.After(d.LastSeenAt) {
		return *d.LastTrafficAt
	}
	return d.LastSeenAt
}
