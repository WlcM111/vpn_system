package billing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"vpn-platform/internal/billing/platega"
	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"

	"github.com/google/uuid"
)

// ============================================================================
// Предложение — за что и на какую сумму выставляется счёт.
//
//   • тариф: его цена плюс места под устройства, которые продлеваются вместе с
//     ним;
//   • места: ещё одно до конца подписки или продление уже купленных.
//
// Сумму и состав считает billing по базе в момент выставления счёта. Бот и сайт
// показывают ту же цену той же функцией (internal/devices), но в команде её не
// передают.
// ============================================================================

type offer struct {
	checkout kafkacontracts.BillingCheckoutType
	planCode kafkacontracts.PlanCode
	days     int
	// amount — «147.00»: YooKassa требует дробное значение.
	amount   string
	currency string
	// title — назначение платежа, его видит плательщик у провайдера.
	title string
	// summary — состав счёта для сообщений бота.
	summary string
	places  *kafkacontracts.PlacesOrder
}

// Ключи payments.metadata, которые нужны только нам и провайдеру не уходят.
const metaSummary = "summary"

// metadata — служебные сведения заказа. Их же видит провайдер, кроме summary.
func (o offer) metadata(orderID string, accountID int64) map[string]string {
	return map[string]string{
		"order_id":      orderID,
		"telegram_id":   fmt.Sprint(accountID),
		"plan_code":     string(o.planCode),
		"duration_days": fmt.Sprint(o.days),
		"checkout_type": string(o.checkout),
		"charge_source": string(kafkacontracts.BillingChargeSourceInitial),
		"attempt_no":    "0",
		metaSummary:     o.summary,
	}
}

// providerMetadata — то, что уходит провайдеру.
func providerMetadata(meta map[string]string) map[string]string {
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		if k != metaSummary && v != "" {
			out[k] = v
		}
	}
	return out
}

// orderSummary — состав сохранённого заказа. У заказов, оформленных до
// появления мест, он восстанавливается из тарифа и суммы.
func orderSummary(meta map[string]string, days int, amount string) string {
	if s := meta[metaSummary]; s != "" {
		return s
	}
	return "Тариф: " + planSummary(days, amount)
}

// planOffer — тариф вместе с местами, которые войдут в его оплату.
func (s *Service) planOffer(ctx context.Context, accountID int64, plan Plan) (offer, error) {
	o := offer{
		checkout: kafkacontracts.BillingCheckoutTypeSubscription,
		planCode: plan.Code,
		days:     plan.DurationDays,
		amount:   plan.AmountValue,
		currency: plan.Currency,
		title:    plan.Title,
		summary:  "Тариф: " + planSummary(plan.DurationDays, plan.AmountValue),
	}
	base, ok := priceMinor(plan.AmountValue)
	if !ok {
		return o, nil // о неверной цене сообщит создание счёта
	}
	sub, places, err := s.repo.DevicePlaces(ctx, accountID)
	if err != nil {
		return offer{}, err
	}
	quote := s.placePricing.PlanQuote(sub, places, plan.DurationDays, time.Now().UTC())
	if quote.Empty() {
		return o, nil
	}
	o.places = quote.Order()
	o.amount = platega.FormatMinor(base + quote.Minor)
	o.title = fmt.Sprintf("%s, устройств сверх тарифа: %d", plan.Title, len(quote.Charges))
	o.summary += fmt.Sprintf("\nУстройства сверх тарифа: %d — %s ₽\nК оплате: %s ₽",
		len(quote.Charges), humanRub(platega.FormatMinor(quote.Minor)), humanRub(o.amount))
	return o, nil
}

// priceMinor — цена в копейках; ok=false — цена не задана или записана неверно.
func priceMinor(v string) (int64, bool) {
	minor, err := platega.ParseDecimalMinor(v)
	return minor, err == nil && minor > 0
}

// deviceOffer — место под ещё одно устройство либо продление купленных мест до
// конца подписки.
func (s *Service) deviceOffer(ctx context.Context, accountID int64, extend bool) (offer, devices.Refusal, error) {
	sub, places, err := s.repo.DevicePlaces(ctx, accountID)
	if err != nil {
		return offer{}, "", err
	}
	quote, refusal := s.placePricing.AddQuote(sub, places, time.Now().UTC())
	name := "Ещё одно место для устройства"
	if extend {
		quote, refusal = s.placePricing.ExtendQuote(sub, places, time.Now().UTC())
		name = "Продление мест для устройств: " + fmt.Sprint(len(quote.Charges))
	}
	if refusal != "" {
		return offer{}, refusal, nil
	}
	until := sub.ExpiresAt.Format("02.01.2006")
	amount := platega.FormatMinor(quote.Minor)
	return offer{
		checkout: kafkacontracts.BillingCheckoutTypeExtraDevice,
		days:     quote.Charges[0].Days,
		amount:   amount,
		currency: "RUB",
		title:    "Место для устройства в подписке, до " + until,
		summary:  fmt.Sprintf("%s — до %s, %s ₽", name, until, humanRub(amount)),
		places:   quote.Order(),
	}, "", nil
}

// HandleCreateDeviceCheckout выставляет счёт за места под устройства.
func (s *Service) HandleCreateDeviceCheckout(ctx context.Context, cmd *kafkacontracts.CreateDeviceCheckoutCommand) error {
	if cmd == nil {
		return fmt.Errorf("nil create device checkout command")
	}
	req := checkoutRequest{
		commandID: strings.TrimSpace(cmd.CommandID),
		accountID: cmd.TelegramID,
		returnURL: cmd.ReturnURL,
		channel:   string(cmd.Channel),
		provider:  cmd.PaymentProvider,
	}
	return s.createCheckout(ctx, req, func(ctx context.Context) (offer, error) {
		o, refusal, err := s.deviceOffer(ctx, cmd.TelegramID, cmd.Extend)
		if err == nil && refusal != "" {
			err = &refusedError{refusal: refusal}
		}
		return o, err
	})
}

// checkoutRequest — запрос счёта из бота или с сайта.
type checkoutRequest struct {
	commandID string
	accountID int64
	returnURL string
	channel   string
	provider  kafkacontracts.BillingPaymentProvider
	saveCard  bool
}

// refusedError — счёт выставить нельзя, и это не сбой.
type refusedError struct{ refusal devices.Refusal }

func (e *refusedError) Error() string { return "device places refused: " + string(e.refusal) }

// createCheckout проверяет канал и способ оплаты, считает предложение и
// выставляет счёт. Правила одни для тарифа и для мест.
func (s *Service) createCheckout(ctx context.Context, req checkoutRequest, build func(context.Context) (offer, error)) error {
	if req.commandID == "" {
		req.commandID = uuid.NewString()
	}
	channel, ok := normalizeChannel(kafkacontracts.CheckoutChannel(req.channel))
	if !ok {
		slog.Error("billing: unsupported checkout channel", "telegram_id", req.accountID, "channel", truncateText(req.channel, 32))
		return fmt.Errorf("%w: unsupported checkout channel", commonkafka.ErrSkip)
	}
	req.channel = channel

	// Способ оплаты выбирает пользователь; провайдер не подменяется молча.
	provider, ok := normalizeProvider(req.provider)
	if channel == channelWeb && provider != kafkacontracts.BillingPaymentProviderPlatega {
		return s.rejectWebProvider(ctx, req)
	}
	if !ok {
		return s.rejectUnknownProvider(ctx, req)
	}
	o, err := build(ctx)
	if err != nil {
		var refused *refusedError
		if errors.As(err, &refused) {
			return s.refuseDeviceCheckout(ctx, req, refused.refusal)
		}
		return err
	}
	if provider == kafkacontracts.BillingPaymentProviderPlatega {
		return s.handleCreatePlategaCheckout(ctx, req, o)
	}
	return s.handleCreateYooKassaCheckout(ctx, req, o)
}

// refuseDeviceCheckout отвечает, почему место сейчас не купить. Обычно это видно
// ещё до нажатия, но состояние могло измениться: подписка закончилась, пока
// человек выбирал.
func (s *Service) refuseDeviceCheckout(ctx context.Context, req checkoutRequest, refusal devices.Refusal) error {
	slog.Info("billing: device place refused", "telegram_id", req.accountID, "channel", req.channel, "reason", string(refusal))
	if req.channel == channelWeb {
		return s.repo.RecordCheckoutOutcome(ctx, req.commandID, req.accountID, "", checkoutRejected)
	}
	n := &kafkacontracts.TgNotification{TelegramID: req.accountID, Message: refusalText(refusal)}
	switch refusal {
	case devices.RefusalMax, devices.RefusalNothing:
		n.Buttons = []kafkacontracts.TgInlineButton{kafkacontracts.DevicesButton}
	default:
		n.Keyboard = kafkacontracts.TgKeyboardBuyMenu
	}
	return s.publishNotification(ctx, n)
}

func refusalText(r devices.Refusal) string {
	switch r {
	case devices.RefusalTrial:
		return "Места для устройств добавляются к платной подписке. Сейчас у вас пробный период — сначала выберите тариф 👇"
	case devices.RefusalGrace:
		return "Последнее продление не прошло. Сначала оплатите подписку, а потом добавьте место для устройства 👇"
	case devices.RefusalMax:
		return "У вас уже наибольшее число мест для устройств. Чтобы подключить новое, отключите одно из прежних."
	case devices.RefusalNothing:
		return "Все ваши места для устройств уже оплачены до конца подписки."
	}
	return "Чтобы добавить место для устройства, нужна действующая подписка. Выберите тариф 👇"
}
