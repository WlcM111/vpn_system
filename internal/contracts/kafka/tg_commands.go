package kafka

type PlanCode string

const (
	PlanCodeMonthly    PlanCode = "monthly_30d"
	PlanCodeQuarterly  PlanCode = "quarterly_90d"
	PlanCodeSemiannual PlanCode = "semiannual_180d"
	PlanCodeAnnual     PlanCode = "annual_360d"
)

type BillingCommandType string

const (
	BillingCommandCreateSubscriptionCheckout BillingCommandType = "billing.create_subscription_checkout"
	BillingCommandBindCard                   BillingCommandType = "billing.bind_card"
	BillingCommandUnbindCard                 BillingCommandType = "billing.unbind_card"
	BillingCommandDisableAutoRenew           BillingCommandType = "billing.disable_auto_renew"
	BillingCommandCreateDeviceCheckout       BillingCommandType = "billing.create_device_checkout"
)

// CheckoutChannel — откуда начата оплата. Значение ставит сервис-отправитель
// команды, из данных пользователя оно не берётся. Пустое значение — бот:
// так выглядят команды, отправленные до появления сайта.
type CheckoutChannel string

const (
	CheckoutChannelBot CheckoutChannel = "bot"
	CheckoutChannelWeb CheckoutChannel = "web"
)

type CreateSubscriptionCheckoutCommand struct {
	Type              BillingCommandType `json:"type"`
	CommandID         string             `json:"command_id"`
	TraceID           string             `json:"trace_id,omitempty"`
	TelegramID        int64              `json:"telegram_id"`
	PlanCode          PlanCode           `json:"plan_code"`
	SavePaymentMethod bool               `json:"save_payment_method,omitempty"`
	ReturnURL         string             `json:"return_url,omitempty"`
	// PaymentProvider — способ оплаты, выбранный пользователем явно:
	// "platega" («Способ 1 - рекомендуемый») или "yookassa" («Способ 2»).
	// Пустое значение — команда старого бота, где был только YooKassa;
	// billing трактует её как "yookassa". Другие значения отклоняются.
	PaymentProvider BillingPaymentProvider `json:"payment_provider,omitempty"`
	// Channel — канал заказа. Для "web" billing принимает только Platega,
	// возвращает покупателя на ReturnURL сайта и отвечает строкой
	// billing_checkout_requests вместо сообщения в Telegram.
	Channel CheckoutChannel `json:"channel,omitempty"`
}

// CreateDeviceCheckoutCommand — оплата мест под устройства сверх тех, что входят
// в тариф (internal/devices). Сколько мест, на какой срок и за какую сумму,
// решает billing по базе: в команде этого нет, подменить нечего.
type CreateDeviceCheckoutCommand struct {
	Type       BillingCommandType `json:"type"`
	CommandID  string             `json:"command_id"`
	TelegramID int64              `json:"telegram_id"`
	// Extend — продлить уже купленные места до конца подписки. Иначе покупается
	// ещё одно место.
	Extend          bool                   `json:"extend,omitempty"`
	ReturnURL       string                 `json:"return_url,omitempty"`
	PaymentProvider BillingPaymentProvider `json:"payment_provider,omitempty"`
	Channel         CheckoutChannel        `json:"channel,omitempty"`
}

type BindCardCommand struct {
	Type       BillingCommandType `json:"type"`
	CommandID  string             `json:"command_id"`
	TelegramID int64              `json:"telegram_id"`
	ReturnURL  string             `json:"return_url,omitempty"`
}

type UnbindCardCommand struct {
	Type       BillingCommandType `json:"type"`
	CommandID  string             `json:"command_id"`
	TelegramID int64              `json:"telegram_id"`
}

type DisableAutoRenewCommand struct {
	Type       BillingCommandType `json:"type"`
	CommandID  string             `json:"command_id"`
	TelegramID int64              `json:"telegram_id"`
	Reason     string             `json:"reason,omitempty"`
}
