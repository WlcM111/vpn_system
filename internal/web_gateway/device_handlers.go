package web_gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/plans"

	"github.com/google/uuid"
)

// ============================================================================
// Устройства. Действия выполняет internal/devices — те же, что и в боте; место
// оплачивается обычным заказом Platega. Правила и цены считает сервер: браузер
// присылает только номер устройства.
// ============================================================================

var (
	errDeviceState = &apiError{Status: 409, Code: "device_state", Message: "Список устройств изменился. Обновите страницу и попробуйте ещё раз."}
	errNoPlace     = &apiError{Status: 409, Code: "no_place", Message: "Свободных мест нет. Отключите другое устройство или добавьте место."}
	errDisconnects = &apiError{Status: 429, Code: "disconnect_limit", Message: "Устройства можно отключать не больше десяти раз в сутки. Попробуйте завтра или напишите в поддержку."}
)

type deviceView struct {
	ID int64 `json:"id"`
	// Status: active — занимает место; waiting — места нет; blocked — отключено
	// владельцем. Reason уточняет waiting: limit, displaced, rotated, trial_used.
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
	Name   string `json:"name"`
	// Phone — телефон или планшет, а не компьютер.
	Phone   bool       `json:"phone"`
	Details string     `json:"details,omitempty"`
	Code    string     `json:"code,omitempty"`
	Added   *time.Time `json:"added,omitempty"`
	Used    time.Time  `json:"used"`
}

func newDeviceView(d *devices.Device) deviceView {
	return deviceView{
		ID: d.ID, Status: string(d.Status), Reason: d.Reason, Name: d.Name(), Phone: d.Phone(), Details: d.Details(), Code: d.Code(),
		Added: d.AddedAt, Used: d.LastUsed(),
	}
}

// placeOffer — что можно оплатить сейчас.
type placeOffer struct {
	RUB   int64     `json:"rub"`
	Count int       `json:"count"`
	Until time.Time `json:"until"`
}

func newPlaceOffer(q devices.Quote) *placeOffer {
	if q.Empty() {
		return nil
	}
	return &placeOffer{RUB: q.Minor / 100, Count: len(q.Charges), Until: q.Until}
}

type devicesView struct {
	// Enforced — предел действует.
	Enforced bool `json:"enforced"`
	Included int  `json:"included"`
	Limit    int  `json:"limit"`
	Free     int  `json:"free"`
	// Live — есть действующая подписка: без неё список виден, но доступа нет.
	Live    bool         `json:"live"`
	Devices []deviceView `json:"devices"`
	// Shared — прежний общий ключ, если им ещё пользуется хотя бы одно
	// устройство аккаунта, и до какого дня он работает.
	Shared *sharedView `json:"shared,omitempty"`

	// Extra — мест сверх тарифа оплачено сейчас, ExtraUntil — до какого дня.
	// Renewing войдут в следующую оплату, Leaving — нет.
	Extra      int        `json:"extra"`
	ExtraUntil *time.Time `json:"extra_until,omitempty"`
	Renewing   int        `json:"renewing"`
	Leaving    int        `json:"leaving"`
	// Rate — цена места словами: «29 ₽ за 30 дней».
	Rate string `json:"rate"`
	// Add и Extend — новое место и продление купленных; AddRefusal — почему
	// места сейчас не купить: no_subscription, trial, grace, max, off.
	Add        *placeOffer     `json:"add,omitempty"`
	AddRefusal devices.Refusal `json:"add_refusal,omitempty"`
	Extend     *placeOffer     `json:"extend,omitempty"`
	// PlanExtra — доплата за места к каждому тарифу, рубли.
	PlanExtra map[string]int64 `json:"plan_extra,omitempty"`
}

type sharedView struct {
	ID    int64     `json:"id"`
	Until time.Time `json:"until"`
}

func (a *App) loadDevices(ctx context.Context, accountID int64) (*devicesView, error) {
	v, err := devices.Load(ctx, a.pool, a.cfg.PlacePricing, accountID, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	out := &devicesView{
		Enforced: v.Enforced, Included: devices.Included, Limit: v.Limit, Free: v.Free(), Live: v.Live,
		Devices: []deviceView{},
		Extra:   len(v.Places), Renewing: v.Renewing(), Leaving: v.Leaving(), Rate: a.cfg.PlacePricing.Rate(),
		Add: newPlaceOffer(v.Add), AddRefusal: v.AddRefusal, Extend: newPlaceOffer(v.Extend),
	}
	for _, list := range [][]*devices.Device{v.Active, v.Waiting, v.Blocked} {
		for _, d := range list {
			out.Devices = append(out.Devices, newDeviceView(d))
		}
	}
	if v.Enforced && v.Shared != nil && v.Shared.LastTrafficAt != nil && time.Since(*v.Shared.LastTrafficAt) < 3*24*time.Hour {
		out.Shared = &sharedView{ID: v.Shared.ID, Until: v.SharedUntil}
	}
	for _, p := range v.Places {
		if out.ExtraUntil == nil || p.PaidUntil.Before(*out.ExtraUntil) {
			out.ExtraUntil = &p.PaidUntil
		}
	}
	for _, p := range plans.All() {
		if q := v.Plan(a.cfg.PlacePricing, p.Days); !q.Empty() {
			if out.PlanExtra == nil {
				out.PlanExtra = make(map[string]int64)
			}
			out.PlanExtra[string(p.Code)] = q.Minor / 100
		}
	}
	return out, nil
}

func (a *App) handleDevices(r *request) (any, error) {
	return a.loadDevices(r.Context(), r.session.AccountID)
}

// deviceAction выполняет действие и возвращает новый список.
func (a *App) deviceAction(r *request, act func(ctx context.Context) error) (any, error) {
	ctx, accountID := r.Context(), r.session.AccountID
	if ok, err := a.limits.hit(ctx, limitDevices, accountKey(accountID)); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	if err := act(ctx); err != nil {
		switch {
		case errors.Is(err, devices.ErrNotFound):
			return nil, errNotFound
		case errors.Is(err, devices.ErrState), errors.Is(err, devices.ErrNoPlace):
			return nil, errDeviceState
		case errors.Is(err, devices.ErrNoFreePlace):
			return nil, errNoPlace
		case errors.Is(err, devices.ErrTooOften):
			return nil, errDisconnects
		}
		return nil, err
	}
	return a.loadDevices(ctx, accountID)
}

func (a *App) handleDeviceDisconnect(r *request) (any, error) {
	var in struct {
		ID int64 `json:"id"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return a.deviceAction(r, func(ctx context.Context) error {
		_, err := devices.Disconnect(ctx, a.pool, r.session.AccountID, in.ID, devices.ActorSite)
		return err
	})
}

func (a *App) handleDeviceRestore(r *request) (any, error) {
	var in struct {
		ID int64 `json:"id"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return a.deviceAction(r, func(ctx context.Context) error {
		_, err := devices.Restore(ctx, a.pool, r.session.AccountID, in.ID, devices.ActorSite)
		return err
	})
}

// handlePlaceRenewal убирает одно место из следующих оплат или возвращает его.
func (a *App) handlePlaceRenewal(r *request) (any, error) {
	var in struct {
		Renew bool `json:"renew"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return a.deviceAction(r, func(ctx context.Context) error {
		_, err := devices.SetRenewal(ctx, a.pool, r.session.AccountID, in.Renew, devices.ActorSite)
		return err
	})
}

// handlePlaceCheckout выставляет счёт за место. Состав и сумму определяет
// billing в момент выставления.
func (a *App) handlePlaceCheckout(r *request) (any, error) {
	var in struct {
		Extend bool `json:"extend"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	ctx, accountID := r.Context(), r.session.AccountID
	if ok, err := a.limits.hit(ctx, limitCheckout, accountKey(accountID)); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	view, err := a.loadDevices(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if in.Extend && view.Extend == nil || !in.Extend && view.Add == nil {
		return nil, errDeviceState
	}
	id := uuid.NewString()
	return a.send(ctx, accountID, commandDeviceCheckout, commonkafka.TopicBillingCommands, id, &kafkacontracts.CreateDeviceCheckoutCommand{
		Type:            kafkacontracts.BillingCommandCreateDeviceCheckout,
		CommandID:       id,
		TelegramID:      accountID,
		Extend:          in.Extend,
		ReturnURL:       a.cfg.PublicURL + "/app/pay/" + id,
		PaymentProvider: kafkacontracts.BillingPaymentProviderPlatega,
		Channel:         kafkacontracts.CheckoutChannelWeb,
	})
}

// recentDevice — устройство, которое только что обновило подписку: по нему
// страница подключения сообщает, что ссылка дошла, или почему доступа нет.
type recentDevice struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
	// At — когда устройство обновило подписку, Traffic — когда по его ключам
	// последний раз шёл трафик.
	At      time.Time  `json:"at"`
	Traffic *time.Time `json:"traffic,omitempty"`
}

func (a *App) recentDevice(ctx context.Context, accountID int64) (*recentDevice, error) {
	d, err := devices.Recent(ctx, a.pool, accountID, time.Now().Add(-30*time.Minute))
	if errors.Is(err, devices.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load recent device: %w", err)
	}
	return &recentDevice{Name: d.Name(), Status: string(d.Status), Reason: d.Reason, At: d.LastSeenAt, Traffic: d.LastTrafficAt}, nil
}
