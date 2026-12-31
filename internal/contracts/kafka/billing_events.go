package kafka

import "time"

type BillingCheckoutType string

const (
	BillingCheckoutTypeSubscription BillingCheckoutType = "subscription_purchase"
	BillingCheckoutTypeBindCard     BillingCheckoutType = "bind_card"
	// BillingCheckoutTypeExtraDevice — места под устройства сверх тарифа.
	BillingCheckoutTypeExtraDevice BillingCheckoutType = "extra_device"
)

type BillingChargeSource string

const (
	BillingChargeSourceInitial   BillingChargeSource = "initial"
	BillingChargeSourceRecurring BillingChargeSource = "recurring"
)

type BillingEventType string

const (
	BillingEventPaymentSucceeded      BillingEventType = "billing.payment_succeeded"
	BillingEventPaymentCanceled       BillingEventType = "billing.payment_canceled"
	BillingEventPaymentMethodBound    BillingEventType = "billing.payment_method_bound"
	BillingEventPaymentMethodGone     BillingEventType = "billing.payment_method_unbound"
	BillingEventRenewalRetryScheduled BillingEventType = "billing.renewal_retry_scheduled"
	BillingEventGraceStarted          BillingEventType = "billing.grace_started"
	BillingEventAccessExpired         BillingEventType = "billing.access_expired"
	BillingEventAutoRenewDisabled     BillingEventType = "billing.auto_renew_disabled"
)

type BillingPaymentSucceededEvent struct {
	Type BillingEventType `json:"type"`
	// CommandID — только у повторного события (billing.RepeatLostPayments): по
	// номеру платежа получатель счёл бы его уже обработанным.
	CommandID        string              `json:"command_id,omitempty"`
	CheckoutType     BillingCheckoutType `json:"checkout_type"`
	ChargeSource     BillingChargeSource `json:"charge_source"`
	TelegramID       int64               `json:"telegram_id"`
	OrderID          string              `json:"order_id"`
	PaymentID        string              `json:"payment_id"`
	PlanCode         PlanCode            `json:"plan_code,omitempty"`
	DurationDays     int                 `json:"duration_days,omitempty"`
	AmountValue      string              `json:"amount_value"`
	Currency         string              `json:"currency"`
	PaymentMethodID  string              `json:"payment_method_id,omitempty"`
	AttemptNo        int                 `json:"attempt_no,omitempty"`
	AutoRenewEnabled bool                `json:"auto_renew_enabled"`
	PaidAt           time.Time           `json:"paid_at"`
	PaymentProvider  string              `json:"payment_provider,omitempty"`
	// OrderedAt — когда оформлен заказ: по нему выбираются условия акции, если
	// оплата подтвердилась уже после её окончания.
	OrderedAt time.Time `json:"ordered_at,omitzero"`
	// Places — места под устройства, оплаченные этим заказом. Есть у покупки
	// мест и у покупки тарифа, в сумму которой они вошли.
	Places *PlacesOrder `json:"places,omitempty"`
}

// PlacesOrder — за какие места и на сколько дней заплачено. Состав фиксируется
// при выставлении счёта: пока его оплачивают, подписку могли продлить, и место
// не должно вырасти вместе с ней бесплатно.
type PlacesOrder struct {
	Items []PlaceItem `json:"items"`
	// Until — конец подписки, до которого оплачены места. Только у покупки мест:
	// при покупке тарифа срок известен после начисления.
	Until time.Time `json:"until,omitzero"`
}

// PlaceItem — одно место заказа.
type PlaceItem struct {
	// ID — номер места (subscription_device_places); 0 — новое.
	ID   int64 `json:"id,omitempty"`
	Days int   `json:"days"`
}

type BillingPaymentCanceledEvent struct {
	Type            BillingEventType    `json:"type"`
	CheckoutType    BillingCheckoutType `json:"checkout_type"`
	ChargeSource    BillingChargeSource `json:"charge_source"`
	TelegramID      int64               `json:"telegram_id"`
	OrderID         string              `json:"order_id"`
	PaymentID       string              `json:"payment_id"`
	Reason          string              `json:"reason,omitempty"`
	AttemptNo       int                 `json:"attempt_no,omitempty"`
	NextRetryAt     *time.Time          `json:"next_retry_at,omitempty"`
	GraceUntil      *time.Time          `json:"grace_until,omitempty"`
	CanceledAt      time.Time           `json:"canceled_at"`
	PaymentProvider string              `json:"payment_provider,omitempty"`
}

type BillingPaymentMethodBoundEvent struct {
	Type            BillingEventType `json:"type"`
	TelegramID      int64            `json:"telegram_id"`
	OrderID         string           `json:"order_id"`
	PaymentID       string           `json:"payment_id"`
	PaymentMethodID string           `json:"payment_method_id"`
	Last4           string           `json:"last4,omitempty"`
	BoundAt         time.Time        `json:"bound_at"`
}

type BillingPaymentMethodUnboundEvent struct {
	Type       BillingEventType `json:"type"`
	TelegramID int64            `json:"telegram_id"`
	UnboundAt  time.Time        `json:"unbound_at"`
}

type BillingRenewalRetryScheduledEvent struct {
	Type        BillingEventType `json:"type"`
	TelegramID  int64            `json:"telegram_id"`
	PlanCode    PlanCode         `json:"plan_code"`
	PaymentID   string           `json:"payment_id,omitempty"`
	Reason      string           `json:"reason,omitempty"`
	AttemptNo   int              `json:"attempt_no"`
	NextRetryAt time.Time        `json:"next_retry_at"`
	CreatedAt   time.Time        `json:"created_at"`
}

type BillingGraceStartedEvent struct {
	Type       BillingEventType `json:"type"`
	TelegramID int64            `json:"telegram_id"`
	PlanCode   PlanCode         `json:"plan_code"`
	PaymentID  string           `json:"payment_id,omitempty"`
	Reason     string           `json:"reason,omitempty"`
	GraceUntil time.Time        `json:"grace_until"`
	StartedAt  time.Time        `json:"started_at"`
}

type BillingAccessExpiredEvent struct {
	Type       BillingEventType `json:"type"`
	TelegramID int64            `json:"telegram_id"`
	Reason     string           `json:"reason,omitempty"`
	ExpiredAt  time.Time        `json:"expired_at"`
}

type BillingAutoRenewDisabledEvent struct {
	Type       BillingEventType `json:"type"`
	TelegramID int64            `json:"telegram_id"`
	Reason     string           `json:"reason,omitempty"`
	DisabledAt time.Time        `json:"disabled_at"`
}

type BillingPaymentProvider string

const (
	BillingPaymentProviderYooKassa  BillingPaymentProvider = "yookassa"
	BillingPaymentProviderCryptoBot BillingPaymentProvider = "cryptobot"
	BillingPaymentProviderPlatega   BillingPaymentProvider = "platega"
)
