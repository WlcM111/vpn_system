package billing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"vpn-platform/internal/billing/platega"
	commonkafka "vpn-platform/internal/common/kafka"
	commonmetrics "vpn-platform/internal/common/metrics"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Service struct {
	repo          *Repository
	producer      *commonkafka.Producer
	client        *http.Client
	cfg           ServiceConfig
	plans         map[kafkacontracts.PlanCode]Plan
	retrySchedule []time.Duration

	// platega — клиент Platega; nil, если Platega не настроена.
	platega    *platega.Client
	plategaCfg PlategaSettings

	// placePricing — цена места под устройство сверх тарифа.
	placePricing devices.Pricing
}

// yooKassaReuseWindow — повторное нажатие «Способ 2» в течение этого времени
// отдаёт ссылку уже созданного неоплаченного платежа на тот же тариф.
const yooKassaReuseWindow = 10 * time.Minute

type ServiceConfig struct {
	YooKassaAPIBase string
	ShopID          string
	SecretKey       string
	ReturnURL       string
	BindAmountRUB   string
	GracePeriod     time.Duration
	// YooKassaCheckoutDisabled — YOOKASSA_CHECKOUT_ENABLED=false: новые счета
	// «Способ 2» не создаются, пользователь получает сообщение о
	// недоступности. Вебхуки и возвраты по уже созданным платежам работают.
	YooKassaCheckoutDisabled bool
}

// yooKassaCheckoutSwitchedOff — YOOKASSA_CHECKOUT_ENABLED выключает приём
// новых оплат через YooKassa теми же значениями, что и PLATEGA_ENABLED
// (false/0/no). Пустое значение — способ включён.
func yooKassaCheckoutSwitchedOff() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("YOOKASSA_CHECKOUT_ENABLED"))) {
	case "false", "0", "no":
		return true
	}
	return false
}

// yooKassaCheckoutAvailable — можно ли сейчас предлагать «Способ 2».
func (s *Service) yooKassaCheckoutAvailable() bool {
	return !s.cfg.YooKassaCheckoutDisabled && s.cfg.ShopID != "" && s.cfg.SecretKey != ""
}

type Plan struct {
	Code         kafkacontracts.PlanCode
	Title        string
	AmountValue  string
	Currency     string
	DurationDays int
}

var ErrDuplicateWebhook = errors.New("duplicate yookassa webhook")

func NewService(repo *Repository, producer *commonkafka.Producer) *Service {
	cfg := ServiceConfig{
		YooKassaAPIBase: "https://api.yookassa.ru/v3",
		ShopID:          strings.TrimSpace(os.Getenv("YOOKASSA_SHOP_ID")),
		SecretKey:       strings.TrimSpace(os.Getenv("YOOKASSA_SECRET_KEY")),
		ReturnURL:       strings.TrimSpace(os.Getenv("YOOKASSA_RETURN_URL")),
		BindAmountRUB:   strings.TrimSpace(os.Getenv("YOOKASSA_BIND_AMOUNT_RUB")),
		GracePeriod:     parseDurationEnv("BILLING_GRACE_PERIOD", 72*time.Hour),

		YooKassaCheckoutDisabled: yooKassaCheckoutSwitchedOff(),
	}
	// Ряд заводится сразу, с нуля: алерт PaymentWithoutActivation сравнивает
	// приросты счётчиков, а появление ряда приростом не считается — первую после
	// запуска оплату без выданной подписки он не увидел бы. Вторую половину
	// сравнения так же заводит user-subscription-service.
	commonmetrics.BillingPaymentsTotal.WithLabelValues("succeeded")

	if cfg.YooKassaCheckoutDisabled {
		slog.Warn("billing: YooKassa checkout is disabled (YOOKASSA_CHECKOUT_ENABLED=false): payment method 2 reports unavailability; webhooks and refunds of existing payments keep working")
	}

	if cfg.BindAmountRUB == "" {
		cfg.BindAmountRUB = "1.00"
	}
	if cfg.ReturnURL == "" {
		cfg.ReturnURL = "https://race-src.com/payment-return"
	}

	if strings.TrimSpace(os.Getenv("YOOKASSA_API_BASE")) != "" {
		cfg.YooKassaAPIBase = strings.TrimSpace(os.Getenv("YOOKASSA_API_BASE"))
	}
	if cfg.ShopID == "" || cfg.SecretKey == "" {
		log.Println("[billing] WARNING: YOOKASSA_SHOP_ID or YOOKASSA_SECRET_KEY is empty; payment creation will fail")
	}

	monthlyPrice := strings.TrimSpace(os.Getenv("PLAN_MONTHLY_PRICE_RUB"))
	if monthlyPrice == "" {
		monthlyPrice = "89.00"
	}
	quarterlyPrice := strings.TrimSpace(os.Getenv("PLAN_QUARTERLY_PRICE_RUB"))
	if quarterlyPrice == "" {
		quarterlyPrice = "249.00"
	}
	semiannualPrice := strings.TrimSpace(os.Getenv("PLAN_SEMIANNUAL_PRICE_RUB"))
	if semiannualPrice == "" {
		semiannualPrice = "439.00"
	}
	annualPrice := strings.TrimSpace(os.Getenv("PLAN_ANNUAL_PRICE_RUB"))
	if annualPrice == "" {
		annualPrice = "799.00"
	}

	plategaCfg, err := LoadPlategaSettings()
	if err != nil {
		// Значения переменных в сообщение не попадают — только их имена.
		slog.Error("billing: Platega configuration is invalid, Platega is disabled", "err", err)
		plategaCfg.Enabled = false
	}
	var plategaClient *platega.Client
	if plategaCfg.Enabled {
		c, err := platega.NewClient(plategaCfg.Client, &http.Client{Timeout: 15 * time.Second})
		if err != nil {
			slog.Error("billing: Platega client init failed, Platega is disabled", "err", err)
			plategaCfg.Enabled = false
		} else {
			plategaClient = c
			slog.Info("billing: Platega enabled",
				"api_base", plategaCfg.Client.BaseURL,
				"payment_method", int(plategaCfg.Client.PaymentMethod))
		}
	} else if err == nil {
		log.Println("[billing] Platega is not configured (PLATEGA_MERCHANT_ID / PLATEGA_SECRET are empty); payment method 1 will report unavailability")
	}
	placePricing, err := devices.LoadPricing()
	if err != nil {
		slog.Error("billing: the price of a device place is invalid, the default is used", "err", err)
		placePricing = devices.DefaultPricing
	}
	for code, price := range map[string]string{
		string(kafkacontracts.PlanCodeMonthly):    monthlyPrice,
		string(kafkacontracts.PlanCodeQuarterly):  quarterlyPrice,
		string(kafkacontracts.PlanCodeSemiannual): semiannualPrice,
		string(kafkacontracts.PlanCodeAnnual):     annualPrice,
	} {
		if v, err := platega.ParseDecimalMinor(price); err != nil || v <= 0 {
			slog.Error("billing: plan price is not a valid amount in RUB (expected like 89 or 89.00)", "plan", code, "value", price)
		}
	}

	return &Service{
		platega:      plategaClient,
		plategaCfg:   plategaCfg,
		placePricing: placePricing,
		repo:         repo,
		producer:     producer,
		client: &http.Client{
			Timeout: 15 * time.Second,
		},
		cfg:           cfg,
		retrySchedule: parseRetryScheduleEnv("BILLING_RETRY_SCHEDULE", []time.Duration{15 * time.Minute, 6 * time.Hour, 24 * time.Hour}),
		plans: map[kafkacontracts.PlanCode]Plan{
			kafkacontracts.PlanCodeMonthly: {
				Code:         kafkacontracts.PlanCodeMonthly,
				Title:        "Подписка на сервис защищённого соединения (30 дней)",
				AmountValue:  fixedAmount(monthlyPrice),
				Currency:     "RUB",
				DurationDays: 30,
			},
			kafkacontracts.PlanCodeQuarterly: {
				Code:         kafkacontracts.PlanCodeQuarterly,
				Title:        "Подписка на сервис защищённого соединения (90 дней)",
				AmountValue:  fixedAmount(quarterlyPrice),
				Currency:     "RUB",
				DurationDays: 90,
			},
			kafkacontracts.PlanCodeSemiannual: {
				Code:         kafkacontracts.PlanCodeSemiannual,
				Title:        "Подписка на сервис защищённого соединения (180 дней)",
				AmountValue:  fixedAmount(semiannualPrice),
				Currency:     "RUB",
				DurationDays: 180,
			},
			kafkacontracts.PlanCodeAnnual: {
				Code:         kafkacontracts.PlanCodeAnnual,
				Title:        "Подписка на сервис защищённого соединения (360 дней)",
				AmountValue:  fixedAmount(annualPrice),
				Currency:     "RUB",
				DurationDays: 360,
			},
		},
	}
}

// fixedAmount приводит цену к виду «89.00»: YooKassa требует дробное значение,
// а в PLAN_*_PRICE_RUB обычно указаны целые рубли.
func fixedAmount(price string) string {
	minor, err := platega.ParseDecimalMinor(price)
	if err != nil {
		return price // о неверной цене уже сообщено выше
	}
	return platega.FormatMinor(minor)
}

func (s *Service) HandleCreateSubscriptionCheckout(
	ctx context.Context,
	cmd *kafkacontracts.CreateSubscriptionCheckoutCommand,
) error {
	if cmd == nil {
		return fmt.Errorf("nil create checkout command")
	}

	plan, ok := s.plans[cmd.PlanCode]
	if !ok {
		return fmt.Errorf("%w: unsupported plan code %q", commonkafka.ErrSkip, truncateText(string(cmd.PlanCode), 32))
	}
	return s.createCheckout(ctx, checkoutRequest{
		commandID: strings.TrimSpace(cmd.CommandID),
		accountID: cmd.TelegramID,
		returnURL: cmd.ReturnURL,
		channel:   string(cmd.Channel),
		provider:  cmd.PaymentProvider,
		saveCard:  cmd.SavePaymentMethod,
	}, func(ctx context.Context) (offer, error) {
		return s.planOffer(ctx, cmd.TelegramID, plan)
	})
}

// handleCreateYooKassaCheckout — оплата «Способ 2» (YooKassa). Логика создания
// платежа прежняя; добавлены переиспользование открытого платежа при
// повторном нажатии и уведомление пользователя при ошибке создания.
func (s *Service) handleCreateYooKassaCheckout(ctx context.Context, req checkoutRequest, o offer) error {
	if s.cfg.YooKassaCheckoutDisabled {
		// Команда могла прийти от старой клавиатуры или быть отправлена до
		// выключения способа: счёт не создаётся, пользователь получает ответ.
		slog.Info("yookassa checkout requested but disabled by YOOKASSA_CHECKOUT_ENABLED", "telegram_id", req.accountID)
		return s.notifyMethodUnavailable(ctx, req.accountID, kafkacontracts.BillingPaymentProviderYooKassa)
	}
	if s.cfg.ShopID == "" || s.cfg.SecretKey == "" {
		slog.Warn("yookassa checkout requested but YooKassa is not configured", "telegram_id", req.accountID)
		return s.notifyMethodUnavailable(ctx, req.accountID, kafkacontracts.BillingPaymentProviderYooKassa)
	}

	reusedOrder, reusedURL, err := s.repo.FindReusableYooKassaPayment(ctx, req.accountID, o, yooKassaReuseWindow)
	if err != nil {
		return err
	}
	if reusedURL != "" {
		slog.Info("yookassa checkout: reusing open payment", "order_id", reusedOrder, "telegram_id", req.accountID)
		return s.publishNotification(ctx, &kafkacontracts.TgNotification{
			TelegramID: req.accountID,
			Message: "💳 У вас уже есть такой же неоплаченный платёж " + methodLabelYooKassa + " — новый не создавался, вот та же ссылка.\n\n" +
				o.summary + ".\n\n" + applyPromise(o.checkout) + " Нажмите кнопку ниже 👇",
			PayURL: reusedURL,
		})
	}

	orderID := req.commandID
	idempotenceKey := "checkout:" + req.commandID

	record := &PaymentRecord{
		OrderID:           orderID,
		TelegramID:        req.accountID,
		CheckoutType:      string(o.checkout),
		PlanCode:          string(o.planCode),
		DurationDays:      o.days,
		Status:            "local_creating",
		AmountValue:       o.amount,
		Currency:          o.currency,
		Description:       o.title,
		IdempotenceKey:    idempotenceKey,
		SavePaymentMethod: req.saveCard,
		CommandID:         req.commandID,
		Metadata:          o.metadata(orderID, req.accountID),
		Places:            o.places,
	}

	if err := s.repo.InsertPayment(ctx, record); err != nil {
		return err
	}

	resp, raw, err := s.createYooKassaPayment(ctx, &yooKassaCreatePaymentRequest{
		Amount: yooKassaAmount{
			Value:    o.amount,
			Currency: o.currency,
		},
		Capture: true,
		Confirmation: &yooKassaConfirmation{
			Type:      "redirect",
			ReturnURL: firstNotEmpty(req.returnURL, s.cfg.ReturnURL),
		},
		Description:       o.title,
		SavePaymentMethod: req.saveCard,
		Metadata:          providerMetadata(record.Metadata),
	}, idempotenceKey)
	if err != nil {
		// Платёж не создан (или исход неизвестен, но ссылки у пользователя нет —
		// оплатить его нельзя). Фиксируем это в строке заказа и сообщаем
		// пользователю вместе с явным выбором другого способа. Повторов
		// consumer'а нет: их заменяет осознанное повторное нажатие.
		return s.finishYooKassaCreateError(ctx, orderID, req.accountID, err)
	}

	if err := s.repo.UpdatePaymentCreated(
		ctx,
		orderID,
		resp.ID,
		resp.Status,
		resp.Confirmation.ConfirmationURL,
		resp.PaymentMethod.ID,
		raw,
	); err != nil {
		return err
	}

	if resp.Status == "succeeded" || resp.Paid {
		record.PaymentID = resp.ID
		record.Status = resp.Status
		return s.syncYooKassaPayment(ctx, record)
	}

	return s.publishNotification(ctx, &kafkacontracts.TgNotification{
		TelegramID: req.accountID,
		Message: "💳 Ссылка на оплату готова — " + methodLabelYooKassa + ".\n\n" +
			o.summary + ".\n\n" + applyPromise(o.checkout) + " Нажмите кнопку ниже, чтобы перейти к оплате 👇",
		PayURL: resp.Confirmation.ConfirmationURL,
	})
}

// applyPromise — что произойдёт после оплаты.
func applyPromise(checkout kafkacontracts.BillingCheckoutType) string {
	if checkout == kafkacontracts.BillingCheckoutTypeExtraDevice {
		return "Место появится автоматически, как только платёж подтвердится."
	}
	return "Подписка активируется автоматически, как только платёж подтвердится."
}

// finishYooKassaCreateError — платёж YooKassa создать не удалось: статус
// заказа и уведомление пользователю записываются в одной транзакции.
func (s *Service) finishYooKassaCreateError(ctx context.Context, orderID string, telegramID int64, cause error) error {
	status := "create_failed"
	var httpErr *yooKassaHTTPError
	if !errors.As(cause, &httpErr) || httpErr.StatusCode >= 500 {
		// Сетевая ошибка или 5xx: исход неизвестен (ссылки у пользователя нет).
		status = "create_unknown"
	}
	slog.Error("yookassa create payment failed", "order_id", orderID, "telegram_id", telegramID, "status", status, "err", cause)

	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	tx, err := s.repo.BeginTx(saveCtx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(saveCtx) }()
	if err := s.repo.MarkYooKassaCreateErrorTx(saveCtx, tx, orderID, status, cause.Error()); err != nil {
		return err
	}
	if err := s.publishNotificationTx(saveCtx, tx, &kafkacontracts.TgNotification{
		TelegramID: telegramID,
		Message:    yooKassaCreateFailedMessage(s.platega != nil),
		Keyboard:   kafkacontracts.TgKeyboardPaymentMethod,
	}); err != nil {
		return err
	}
	return tx.Commit(saveCtx)
}

// yooKassaCreateFailedMessage — текст пользователю, когда платёж YooKassa
// создать не удалось. «Способ 1» предлагается, только если Platega принимает
// оплату: иначе пользователь получил бы ответ «способ недоступен» на
// рекомендованный ему же способ (зеркально plategaCreateFailedNotification).
func yooKassaCreateFailedMessage(plategaAvailable bool) string {
	if !plategaAvailable {
		return "❌ Не удалось создать платёж " + methodLabelYooKassa + ". Деньги не списывались.\n\n" +
			"Попробуйте этот способ ещё раз чуть позже 👇"
	}
	return "❌ Не удалось создать платёж " + methodLabelYooKassa + ". Деньги не списывались.\n\n" +
		"Оплатите " + methodLabelPlatega + " или попробуйте этот способ ещё раз чуть позже 👇"
}

// yooKassaHTTPError — ответ YooKassa с кодом не 200/202.
type yooKassaHTTPError struct {
	StatusCode int
	Body       string
}

func (e *yooKassaHTTPError) Error() string {
	return fmt.Sprintf("yookassa create payment http=%d body=%s", e.StatusCode, e.Body)
}

func (s *Service) HandleBindCard(
	ctx context.Context,
	cmd *kafkacontracts.BindCardCommand,
) error {
	if cmd == nil {
		return fmt.Errorf("nil bind card command")
	}

	commandID := strings.TrimSpace(cmd.CommandID)
	if commandID == "" {
		commandID = uuid.NewString()
	}
	orderID := commandID
	idempotenceKey := "bind-card:" + commandID

	record := &PaymentRecord{
		OrderID:           orderID,
		TelegramID:        cmd.TelegramID,
		CheckoutType:      string(kafkacontracts.BillingCheckoutTypeBindCard),
		Status:            "local_creating",
		AmountValue:       s.cfg.BindAmountRUB,
		Currency:          "RUB",
		Description:       "Привязка карты для будущих списаний",
		IdempotenceKey:    idempotenceKey,
		SavePaymentMethod: true,
		CommandID:         commandID,
		Metadata: map[string]string{
			"order_id":      orderID,
			"telegram_id":   strconv.FormatInt(cmd.TelegramID, 10),
			"checkout_type": string(kafkacontracts.BillingCheckoutTypeBindCard),
		},
	}

	if err := s.repo.InsertPayment(ctx, record); err != nil {
		return err
	}

	resp, raw, err := s.createYooKassaPayment(ctx, &yooKassaCreatePaymentRequest{
		Amount: yooKassaAmount{
			Value:    s.cfg.BindAmountRUB,
			Currency: "RUB",
		},
		Capture: true,
		Confirmation: &yooKassaConfirmation{
			Type:      "redirect",
			ReturnURL: firstNotEmpty(cmd.ReturnURL, s.cfg.ReturnURL),
		},
		Description:       "Привязка карты для будущих списаний",
		SavePaymentMethod: true,
		Metadata:          record.Metadata,
	}, idempotenceKey)
	if err != nil {
		// YooKassa недоступна по любой причине — уведомляем пользователя и
		// прекращаем обработку без retry-шторма (см. notifyCardPaymentUnavailable).
		return s.notifyCardPaymentUnavailable(ctx, cmd.TelegramID, err)
	}

	if err := s.repo.UpdatePaymentCreated(
		ctx,
		orderID,
		resp.ID,
		resp.Status,
		resp.Confirmation.ConfirmationURL,
		resp.PaymentMethod.ID,
		raw,
	); err != nil {
		return err
	}

	text := fmt.Sprintf(
		"🔗 Ссылка для привязки карты готова.\n\nПосле успешной привязки сервис автоматически вернет %s ₽.\n\n%s",
		s.cfg.BindAmountRUB,
		resp.Confirmation.ConfirmationURL,
	)
	return s.publishNotification(ctx, &kafkacontracts.TgNotification{
		TelegramID: cmd.TelegramID,
		Message:    text,
	})
}

func (s *Service) HandleUnbindCard(
	ctx context.Context,
	cmd *kafkacontracts.UnbindCardCommand,
) error {
	if cmd == nil {
		return fmt.Errorf("nil unbind card command")
	}

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.repo.ClearCustomerBindingTx(ctx, tx, cmd.TelegramID); err != nil {
		return err
	}
	if _, err := s.repo.DisableAutoRenewTx(ctx, tx, cmd.TelegramID, "payment_method_unbound"); err != nil {
		return err
	}
	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingPaymentMethodUnboundEvent{
		Type:       kafkacontracts.BillingEventPaymentMethodGone,
		TelegramID: cmd.TelegramID,
		UnboundAt:  time.Now().UTC(),
	}); err != nil {
		return err
	}
	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingAutoRenewDisabledEvent{
		Type:       kafkacontracts.BillingEventAutoRenewDisabled,
		TelegramID: cmd.TelegramID,
		Reason:     "payment_method_unbound",
		DisabledAt: time.Now().UTC(),
	}); err != nil {
		return err
	}
	if err := s.publishNotificationTx(ctx, tx, &kafkacontracts.TgNotification{
		TelegramID: cmd.TelegramID,
		Message:    "✅ Сохраненный способ оплаты удален. Автопродление отключено, уже оплаченный период сохранится.",
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) HandleDisableAutoRenew(ctx context.Context, cmd *kafkacontracts.DisableAutoRenewCommand) error {
	if cmd == nil {
		return fmt.Errorf("nil disable auto-renew command")
	}
	reason := firstNotEmpty(cmd.Reason, "disabled_by_command")

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := s.repo.DisableAutoRenewTx(ctx, tx, cmd.TelegramID, reason); err != nil {
		return err
	}
	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingAutoRenewDisabledEvent{
		Type:       kafkacontracts.BillingEventAutoRenewDisabled,
		TelegramID: cmd.TelegramID,
		Reason:     reason,
		DisabledAt: time.Now().UTC(),
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) ProcessWebhook(ctx context.Context, n *yooKassaWebhookNotification, raw json.RawMessage, fingerprint string) error {
	if n == nil {
		return fmt.Errorf("nil webhook")
	}
	if n.Type != "notification" {
		return fmt.Errorf("unexpected webhook type: %s", n.Type)
	}
	if n.Object.ID == "" {
		return fmt.Errorf("empty payment id in webhook")
	}

	inserted, err := s.repo.RecordWebhookFingerprint(ctx, n.Object.ID, n.Event, fingerprint, raw)
	if err != nil {
		return err
	}
	if !inserted {
		return ErrDuplicateWebhook
	}

	// Обработку выносим в отдельный метод: если она упадёт транзиентно (таймаут
	// запроса к YooKassa, блип БД), удаляем отпечаток, иначе повторный вебхук
	// YooKassa придёт с тем же fingerprint, попадёт в ErrDuplicateWebhook и событие
	// будет потеряно навсегда (деньги списаны, подписка не активирована).
	if err := s.processWebhookPayload(ctx, n); err != nil {
		if delErr := s.repo.DeleteWebhookFingerprint(ctx, n.Object.ID, n.Event, fingerprint); delErr != nil {
			slog.Error("failed to delete webhook fingerprint after processing error",
				"payment_id", n.Object.ID, "event", n.Event, "delete_err", delErr, "orig_err", err)
		}
		return err
	}
	return nil
}

// processWebhookPayload находит заказ и сверяет его с YooKassa. Содержимое
// уведомления, кроме ID платежа, на заказ не влияет. Вызывается из
// ProcessWebhook уже после дедупликации; при ошибке вызывающий удаляет отпечаток,
// чтобы повторная доставка вебхука была обработана заново.
func (s *Service) processWebhookPayload(ctx context.Context, n *yooKassaWebhookNotification) error {
	switch n.Event {
	case "payment.succeeded", "payment.canceled", "payment.waiting_for_capture":
	default:
		log.Printf("[billing] webhook ignored event=%s payment_id=%s", n.Event, n.Object.ID)
		return nil
	}
	record, err := s.repo.GetPaymentByPaymentID(ctx, n.Object.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		record, err = s.adoptYooKassaPayment(ctx, n.Object.ID)
	}
	if err != nil || record == nil {
		return err
	}
	return s.syncYooKassaPayment(ctx, record)
}

// adoptYooKassaPayment находит заказ платежа, номера которого в базе нет: ответ
// YooKassa на создание потерялся (обрыв связи, перезапуск), а платёж прошёл.
// Заказ называет сама YooKassa в metadata — по авторизованному запросу, а не по
// содержимому уведомления. nil — платёж не наш.
func (s *Service) adoptYooKassaPayment(ctx context.Context, paymentID string) (*PaymentRecord, error) {
	p, _, err := s.fetchYooKassaPayment(ctx, paymentID)
	if err != nil {
		var httpErr *yooKassaHTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound {
			slog.Warn("yookassa webhook about a payment YooKassa does not know", "payment_id", truncateText(paymentID, 64))
			return nil, nil
		}
		return nil, err
	}
	orderID := p.Metadata["order_id"]
	if orderID == "" {
		slog.Warn("yookassa webhook: the payment is not ours", "payment_id", paymentID)
		return nil, nil
	}
	adopted, err := s.repo.AttachYooKassaPayment(ctx, orderID, paymentID)
	if err != nil {
		return nil, err
	}
	if !adopted {
		slog.Error("yookassa webhook: no order for the payment", "payment_id", paymentID, "order_id", truncateText(orderID, 100))
		return nil, nil
	}
	slog.Warn("yookassa payment attached to its order by metadata", "payment_id", paymentID, "order_id", orderID)
	return s.repo.GetPaymentByPaymentID(ctx, paymentID)
}

// handlePaymentSucceeded применяет оплату, подтверждённую YooKassa (p — ответ
// GET /payments/{id}, уже сверенный с заказом).
func (s *Service) handlePaymentSucceeded(ctx context.Context, record *PaymentRecord, p *yooKassaPaymentResponse, raw json.RawMessage) error {
	switch record.CheckoutType {
	case string(kafkacontracts.BillingCheckoutTypeSubscription), string(kafkacontracts.BillingCheckoutTypeExtraDevice):
		return s.handleSubscriptionPaymentSucceeded(ctx, record, p, raw)

	case string(kafkacontracts.BillingCheckoutTypeBindCard):
		return s.handleBindCardPaymentSucceeded(ctx, record, p, raw)

	default:
		return fmt.Errorf("unknown checkout type: %s", record.CheckoutType)
	}
}

func (s *Service) handleSubscriptionPaymentSucceeded(ctx context.Context, record *PaymentRecord, p *yooKassaPaymentResponse, raw json.RawMessage) error {
	paidAt := time.Now().UTC()
	chargeSource := billingChargeSourceFromMetadata(record.Metadata)
	attemptNo := intFromMetadata(record.Metadata, "attempt_no")
	paymentMethodID := firstNotEmpty(p.PaymentMethod.ID, record.PaymentMethodID)
	// Автопродление включаем ТОЛЬКО если метод реально сохранён (saved=true).
	// YooKassa всегда присылает payment_method.id, но при save_payment_method=false
	// метод не сохранён и повторное списание по нему невозможно — иначе получим
	// recurring-профиль, который гарантированно упадёт при следующем списании.
	forPlan := record.CheckoutType == string(kafkacontracts.BillingCheckoutTypeSubscription)
	recurring := chargeSource == kafkacontracts.BillingChargeSourceRecurring
	autoRenewEnabled := forPlan && paymentMethodID != "" && p.PaymentMethod.Saved
	fallbackNextChargeAt := paidAt.Add(time.Duration(record.DurationDays) * 24 * time.Hour)

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	first, err := s.repo.ClaimYooKassaPaidTx(ctx, tx, record.PaymentID, paymentMethodID, raw)
	if err != nil {
		return err
	}
	if !first {
		slog.Info("yookassa: payment already applied", "order_id", record.OrderID, "payment_id", record.PaymentID)
		return nil
	}

	renewalStopped := false
	switch {
	case recurring:
		// Списание по сохранённой карте: профиль уже есть, автопродление идёт
		// дальше, если его не выключили, пока шло списание. Дату уточнит событие
		// активации.
		if autoRenewEnabled, err = s.repo.MarkRecurringSuccessTx(ctx, tx, record.TelegramID, record.PaymentID, fallbackNextChargeAt); err != nil {
			return err
		}
	case autoRenewEnabled:
		if err := s.repo.SaveCustomerBindingTx(ctx, tx, record.TelegramID, paymentMethodID,
			p.PaymentMethod.Type,
			p.PaymentMethod.Card.Last4,
			p.PaymentMethod.Card.ExpiryMonth,
			p.PaymentMethod.Card.ExpiryYear,
		); err != nil {
			return err
		}
		if err := s.repo.UpsertRecurringProfileTx(ctx, tx, &RecurringProfile{
			TelegramID:       record.TelegramID,
			PlanCode:         kafkacontracts.PlanCode(record.PlanCode),
			DurationDays:     record.DurationDays,
			AmountValue:      s.plans[kafkacontracts.PlanCode(record.PlanCode)].AmountValue,
			Currency:         record.Currency,
			PaymentMethodID:  paymentMethodID,
			AutoRenewEnabled: true,
			Status:           "active",
			NextChargeAt:     &fallbackNextChargeAt,
			LastPaymentID:    record.PaymentID,
		}); err != nil {
			return err
		}
	case forPlan:
		// Разовая оплата без сохранения карты: прежнее автосписание больше не
		// нужно. Подписка обязана узнать об этом — иначе она считала бы, что
		// биллинг её продлит, и закрылась бы на неделю позже.
		if renewalStopped, err = s.repo.DisableAutoRenewTx(ctx, tx, record.TelegramID, "payment_method_id_missing"); err != nil {
			return err
		}
	}

	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingPaymentSucceededEvent{
		Type:             kafkacontracts.BillingEventPaymentSucceeded,
		CheckoutType:     kafkacontracts.BillingCheckoutType(record.CheckoutType),
		ChargeSource:     chargeSource,
		TelegramID:       record.TelegramID,
		OrderID:          record.OrderID,
		PaymentID:        record.PaymentID,
		PlanCode:         kafkacontracts.PlanCode(record.PlanCode),
		DurationDays:     record.DurationDays,
		AmountValue:      record.AmountValue,
		Currency:         record.Currency,
		PaymentMethodID:  paymentMethodID,
		AttemptNo:        attemptNo,
		AutoRenewEnabled: autoRenewEnabled,
		PaidAt:           paidAt,
		PaymentProvider:  string(kafkacontracts.BillingPaymentProviderYooKassa),
		OrderedAt:        record.CreatedAt,
		Places:           record.Places,
	}); err != nil {
		return err
	}
	if renewalStopped {
		if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingAutoRenewDisabledEvent{
			Type:       kafkacontracts.BillingEventAutoRenewDisabled,
			TelegramID: record.TelegramID,
			Reason:     "payment_method_id_missing",
			DisabledAt: paidAt,
		}); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	countYooKassaPayment("succeeded")
	return nil
}

func (s *Service) handleBindCardPaymentSucceeded(ctx context.Context, record *PaymentRecord, p *yooKassaPaymentResponse, raw json.RawMessage) error {
	// Refund мы делаем вне транзакции с БД и outbox — у YooKassa собственная идемпотентность,
	// а если refund упал, мы кладём запись в billing_pending_refunds (тоже в основной tx).
	var refundErr error
	if record.AmountValue != "" && record.AmountValue != "0" && record.AmountValue != "0.00" {
		refundErr = s.createRefund(ctx, record.PaymentID, record.AmountValue, record.Currency)
	}

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	first, err := s.repo.ClaimYooKassaPaidTx(ctx, tx, record.PaymentID, p.PaymentMethod.ID, raw)
	if err != nil || !first {
		return err
	}

	if p.PaymentMethod.ID != "" {
		if err := s.repo.SaveCustomerBindingTx(ctx, tx,
			record.TelegramID,
			p.PaymentMethod.ID,
			p.PaymentMethod.Type,
			p.PaymentMethod.Card.Last4,
			p.PaymentMethod.Card.ExpiryMonth,
			p.PaymentMethod.Card.ExpiryYear,
		); err != nil {
			return err
		}
	}

	if refundErr != nil {
		if addErr := s.repo.AddPendingRefundTx(ctx, tx, record.PaymentID, record.AmountValue, record.Currency, refundErr.Error()); addErr != nil {
			return addErr
		}
	}

	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingPaymentMethodBoundEvent{
		Type:            kafkacontracts.BillingEventPaymentMethodBound,
		TelegramID:      record.TelegramID,
		OrderID:         record.OrderID,
		PaymentID:       record.PaymentID,
		PaymentMethodID: p.PaymentMethod.ID,
		Last4:           p.PaymentMethod.Card.Last4,
		BoundAt:         time.Now().UTC(),
	}); err != nil {
		return err
	}
	if err := s.publishNotificationTx(ctx, tx, &kafkacontracts.TgNotification{
		TelegramID: record.TelegramID,
		Message:    "✅ Карта успешно привязана. Теперь можно оформить подписку.",
		Keyboard:   kafkacontracts.TgKeyboardBuyMenu,
	}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	countYooKassaPayment("succeeded")
	return nil
}

// handlePaymentCanceled применяет отмену, подтверждённую YooKassa. Событие,
// повтор автосписания и сообщение пишутся в одной транзакции с отметкой заказа:
// сбой посередине не оставит отмену без последствий.
func (s *Service) handlePaymentCanceled(ctx context.Context, record *PaymentRecord, p *yooKassaPaymentResponse, raw json.RawMessage) error {
	chargeSource := billingChargeSourceFromMetadata(record.Metadata)
	attemptNo := intFromMetadata(record.Metadata, "attempt_no")
	reason := firstNotEmpty(p.CancellationDetails.Reason, "payment_canceled")

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	first, err := s.repo.ClaimYooKassaCanceledTx(ctx, tx, record.PaymentID, p.CancellationDetails.Reason, raw)
	if err != nil || !first {
		return err
	}

	var nextRetryAt *time.Time
	var graceUntil *time.Time
	if record.CheckoutType == string(kafkacontracts.BillingCheckoutTypeSubscription) && chargeSource == kafkacontracts.BillingChargeSourceRecurring {
		nextRetryAt, graceUntil, err = s.recurringPaymentFailedTx(ctx, tx, record.TelegramID, kafkacontracts.PlanCode(record.PlanCode), record.PaymentID, attemptNo, reason)
		if err != nil {
			return err
		}
	}

	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingPaymentCanceledEvent{
		Type:            kafkacontracts.BillingEventPaymentCanceled,
		CheckoutType:    kafkacontracts.BillingCheckoutType(record.CheckoutType),
		ChargeSource:    chargeSource,
		TelegramID:      record.TelegramID,
		OrderID:         record.OrderID,
		PaymentID:       record.PaymentID,
		Reason:          reason,
		AttemptNo:       attemptNo,
		NextRetryAt:     nextRetryAt,
		GraceUntil:      graceUntil,
		CanceledAt:      time.Now().UTC(),
		PaymentProvider: string(kafkacontracts.BillingPaymentProviderYooKassa),
	}); err != nil {
		return err
	}

	if chargeSource != kafkacontracts.BillingChargeSourceRecurring {
		// Брошенный счёт отменяется через час, когда человек уже мог оплатить
		// другой: сообщение «платёж отменён» его только напугает.
		newer, err := s.repo.HasNewerOrderTx(ctx, tx, record.TelegramID, record.OrderID, record.CreatedAt)
		if err != nil {
			return err
		}
		if !newer {
			if err := s.publishNotificationTx(ctx, tx, &kafkacontracts.TgNotification{
				TelegramID: record.TelegramID,
				Message:    "Платёж отменён или не завершён. Деньги не списывались.\n\nЧтобы оплатить заново, выберите тариф 👇",
				Keyboard:   kafkacontracts.TgKeyboardBuyMenu,
			}); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	countYooKassaPayment("canceled")
	return nil
}

func (s *Service) ProcessDueRenewals(ctx context.Context, limit int) error {
	if limit <= 0 {
		limit = 50
	}
	profiles, err := s.repo.LockDueRenewals(ctx, time.Now().UTC(), limit)
	if err != nil {
		return err
	}

	for _, p := range profiles {
		opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		if err := s.chargeRecurringProfile(opCtx, &p); err != nil {
			log.Printf("[billing] recurring charge failed telegram_id=%d err=%v", p.TelegramID, err)
		}
		cancel()
	}

	return nil
}

func (s *Service) ProcessExpiredGrace(ctx context.Context, limit int) error {
	if limit <= 0 {
		limit = 50
	}
	profiles, err := s.repo.LockExpiredGraceProfiles(ctx, time.Now().UTC(), limit)
	if err != nil {
		return err
	}

	for _, p := range profiles {
		reason := firstNotEmpty(p.LastFailureReason, "grace_period_expired")

		tx, err := s.repo.BeginTx(ctx)
		if err != nil {
			slog.Error("billing begin tx for suspend failed", "telegram_id", p.TelegramID, "err", err)
			continue
		}
		closed, err := s.repo.SuspendExpiredGraceTx(ctx, tx, p.TelegramID, reason)
		if err != nil || !closed {
			if err != nil {
				slog.Error("billing suspend grace profile failed", "telegram_id", p.TelegramID, "err", err)
			}
			_ = tx.Rollback(ctx)
			continue
		}
		if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingAccessExpiredEvent{
			Type:       kafkacontracts.BillingEventAccessExpired,
			TelegramID: p.TelegramID,
			Reason:     reason,
			ExpiredAt:  time.Now().UTC(),
		}); err != nil {
			slog.Error("billing publish access expired enqueue failed", "telegram_id", p.TelegramID, "err", err)
			_ = tx.Rollback(ctx)
			continue
		}
		if err := tx.Commit(ctx); err != nil {
			slog.Error("billing commit suspend grace tx failed", "telegram_id", p.TelegramID, "err", err)
		}
	}

	return nil
}

func (s *Service) HandleSubscriptionActivated(ctx context.Context, event *kafkacontracts.SubscriptionActivatedEvent) error {
	if event == nil {
		return nil
	}
	// Срок мог сдвинуть любой источник: оплата другим способом, бонус,
	// бесплатный месяц. Без профиля автосписания запрос ничего не меняет.
	return s.repo.UpdateNextChargeAt(ctx, event.TelegramID, event.ActiveUntil)
}

func (s *Service) chargeRecurringProfile(ctx context.Context, p *RecurringProfile) error {
	if p == nil {
		return fmt.Errorf("nil recurring profile")
	}
	if p.PaymentMethodID == "" || !p.AutoRenewEnabled {
		return nil
	}

	now := time.Now().UTC()
	sub, places, err := s.repo.DevicePlaces(ctx, p.TelegramID)
	if err != nil {
		return err
	}
	if sub.Status == "active" && sub.ExpiresAt.After(now.Add(time.Hour)) {
		// Пока профиль ждал очереди, подписку продлили иначе: списывать не за что.
		return s.repo.PostponeRenewal(ctx, p.TelegramID, sub.ExpiresAt)
	}

	attemptNo := p.RetryCount + 1
	// Номер заказа — он же ключ идемпотентности — свой у каждого списания:
	// дата входит в него. Раньше он повторялся каждый месяц, и оплата второго
	// месяца считалась уже применённой: деньги списаны, подписка не продлена.
	due := now
	if p.NextChargeAt != nil {
		due = *p.NextChargeAt
	}
	orderID := fmt.Sprintf("renewal:%d:%s:%d:%d", p.TelegramID, p.PlanCode, due.Unix(), attemptNo)
	idempotenceKey := orderID
	description := fmt.Sprintf("Автопродление подписки на сервис защищённого соединения (%s)", p.PlanCode)

	amount := p.AmountValue
	quote := s.placePricing.PlanQuote(sub, places, p.DurationDays, now)
	if base, err := platega.ParseDecimalMinor(amount); err == nil && !quote.Empty() {
		amount = platega.FormatMinor(base + quote.Minor)
	}

	record := &PaymentRecord{
		OrderID:           orderID,
		TelegramID:        p.TelegramID,
		CheckoutType:      string(kafkacontracts.BillingCheckoutTypeSubscription),
		PlanCode:          string(p.PlanCode),
		DurationDays:      p.DurationDays,
		Status:            "local_creating",
		AmountValue:       amount,
		Currency:          p.Currency,
		Description:       description,
		IdempotenceKey:    idempotenceKey,
		SavePaymentMethod: false,
		PaymentMethodID:   p.PaymentMethodID,
		Metadata: map[string]string{
			"order_id":      orderID,
			"telegram_id":   strconv.FormatInt(p.TelegramID, 10),
			"plan_code":     string(p.PlanCode),
			"duration_days": strconv.Itoa(p.DurationDays),
			"checkout_type": string(kafkacontracts.BillingCheckoutTypeSubscription),
			"charge_source": string(kafkacontracts.BillingChargeSourceRecurring),
			"attempt_no":    strconv.Itoa(attemptNo),
		},
		Places: quote.Order(),
	}

	if err := s.repo.InsertPayment(ctx, record); err != nil {
		return err
	}
	// Повтор той же попытки: сумма и состав — из уже созданного заказа. С тем же
	// ключом YooKassa ждёт тот же запрос.
	if record, err = s.repo.GetPaymentByOrderID(ctx, orderID); err != nil {
		return err
	}

	resp, raw, err := s.createYooKassaPayment(ctx, &yooKassaCreatePaymentRequest{
		Amount: yooKassaAmount{
			Value:    record.AmountValue,
			Currency: record.Currency,
		},
		Capture:         true,
		PaymentMethodID: p.PaymentMethodID,
		Description:     description,
		Metadata:        providerMetadata(record.Metadata),
	}, idempotenceKey)
	if err != nil {
		var httpErr *yooKassaHTTPError
		if !errors.As(err, &httpErr) || httpErr.StatusCode >= 500 {
			// Дошёл ли запрос, неизвестно. Новая попытка с новым ключом списала бы
			// деньги второй раз, поэтому профиль остаётся в обработке и через
			// полчаса берётся снова — с тем же ключом (LockDueRenewals).
			return fmt.Errorf("renewal outcome is unknown, the same attempt will be repeated: %w", err)
		}
		_, _, failErr := s.handleRecurringPaymentFailed(ctx, p.TelegramID, p.PlanCode, "", attemptNo, err.Error())
		if failErr != nil {
			return failErr
		}
		return err
	}

	if err := s.repo.UpdatePaymentCreated(
		ctx,
		orderID,
		resp.ID,
		resp.Status,
		resp.Confirmation.ConfirmationURL,
		resp.PaymentMethod.ID,
		raw,
	); err != nil {
		return err
	}

	record.PaymentID = resp.ID
	record.Status = resp.Status
	if resp.Status == "succeeded" || resp.Paid {
		return s.syncYooKassaPayment(ctx, record)
	}

	if resp.Status == "canceled" {
		_, _, err := s.handleRecurringPaymentFailed(ctx, p.TelegramID, p.PlanCode, resp.ID, attemptNo, "payment_canceled")
		return err
	}

	return nil
}

func (s *Service) handleRecurringPaymentFailed(ctx context.Context, telegramID int64, planCode kafkacontracts.PlanCode, paymentID string, attemptNo int, reason string) (*time.Time, *time.Time, error) {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	nextRetryAt, graceUntil, err := s.recurringPaymentFailedTx(ctx, tx, telegramID, planCode, paymentID, attemptNo, reason)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return nextRetryAt, graceUntil, nil
}

// recurringPaymentFailedTx планирует повтор автосписания, а после последней
// попытки открывает льготный период.
func (s *Service) recurringPaymentFailedTx(ctx context.Context, tx pgx.Tx, telegramID int64, planCode kafkacontracts.PlanCode, paymentID string, attemptNo int, reason string) (*time.Time, *time.Time, error) {
	now := time.Now().UTC()
	if attemptNo < 1 {
		attemptNo = 1
	}

	if attemptNo <= len(s.retrySchedule) {
		nextRetryAt := now.Add(s.retrySchedule[attemptNo-1])
		if err := s.repo.ScheduleRenewalRetryTx(ctx, tx, telegramID, nextRetryAt, attemptNo, reason, paymentID); err != nil {
			return nil, nil, err
		}
		if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingRenewalRetryScheduledEvent{
			Type:        kafkacontracts.BillingEventRenewalRetryScheduled,
			TelegramID:  telegramID,
			PlanCode:    planCode,
			PaymentID:   paymentID,
			Reason:      reason,
			AttemptNo:   attemptNo,
			NextRetryAt: nextRetryAt,
			CreatedAt:   now,
		}); err != nil {
			return nil, nil, err
		}
		return &nextRetryAt, nil, nil
	}

	graceUntil := now.Add(s.cfg.GracePeriod)
	if err := s.repo.StartGracePeriodTx(ctx, tx, telegramID, graceUntil, reason, paymentID); err != nil {
		return nil, nil, err
	}
	if err := s.publishBillingEventTx(ctx, tx, &kafkacontracts.BillingGraceStartedEvent{
		Type:       kafkacontracts.BillingEventGraceStarted,
		TelegramID: telegramID,
		PlanCode:   planCode,
		PaymentID:  paymentID,
		Reason:     reason,
		GraceUntil: graceUntil,
		StartedAt:  now,
	}); err != nil {
		return nil, nil, err
	}
	return nil, &graceUntil, nil
}

func (s *Service) ProcessPendingRefunds(ctx context.Context, limit int) error {
	items, err := s.repo.LockDueRefunds(ctx, time.Now().UTC(), limit)
	if err != nil {
		return err
	}
	for _, item := range items {
		opCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := s.createRefund(opCtx, item.PaymentID, item.AmountValue, item.Currency)
		cancel()
		if err != nil {
			// Возврат обещан человеку, поэтому попытки не прекращаются: пауза
			// растёт до четырёх часов, а в журнале остаётся ошибка.
			slog.Error("yookassa refund failed", "payment_id", item.PaymentID, "attempt", item.Attempts, "err", err)
			_ = s.repo.MarkRefundRetry(ctx, item.PaymentID, err.Error(), item.Attempts)
			continue
		}
		_ = s.repo.MarkRefundSucceeded(ctx, item.PaymentID)
	}
	return nil
}

func (s *Service) createYooKassaPayment(
	ctx context.Context,
	reqBody *yooKassaCreatePaymentRequest,
	idempotenceKey string,
) (*yooKassaPaymentResponse, json.RawMessage, error) {
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.YooKassaAPIBase+"/payments", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, nil, err
	}

	req.SetBasicAuth(s.cfg.ShopID, s.cfg.SecretKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotence-Key", idempotenceKey)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		return nil, raw, &yooKassaHTTPError{StatusCode: resp.StatusCode, Body: truncateText(string(raw), 1000)}
	}

	var parsed yooKassaPaymentResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, raw, err
	}

	return &parsed, raw, nil
}

func (s *Service) createRefund(
	ctx context.Context,
	paymentID string,
	amountValue string,
	currency string,
) error {
	body, err := json.Marshal(map[string]any{
		"payment_id": paymentID,
		"amount": map[string]string{
			"value":    amountValue,
			"currency": currency,
		},
	})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.YooKassaAPIBase+"/refunds", bytes.NewReader(body))
	if err != nil {
		return err
	}

	req.SetBasicAuth(s.cfg.ShopID, s.cfg.SecretKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotence-Key", "refund:"+paymentID)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("yookassa refund http=%d body=%s", resp.StatusCode, string(raw))
	}

	return nil
}

func (s *Service) publishNotificationTx(ctx context.Context, tx pgx.Tx, n *kafkacontracts.TgNotification) error {
	if n == nil {
		return nil
	}
	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "telegram",
		AggregateID:   fmt.Sprint(n.TelegramID),
		Topic:         commonkafka.TopicTgNotifications,
		MessageKey:    fmt.Sprint(n.TelegramID),
		EventType:     "tg.notification",
		Payload:       n,
	})
}

func (s *Service) publishNotification(ctx context.Context, n *kafkacontracts.TgNotification) error {
	if n == nil {
		return nil
	}
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.publishNotificationTx(ctx, tx, n); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func billingChargeSourceFromMetadata(meta map[string]string) kafkacontracts.BillingChargeSource {
	if meta == nil {
		return kafkacontracts.BillingChargeSourceInitial
	}
	if meta["charge_source"] == string(kafkacontracts.BillingChargeSourceRecurring) {
		return kafkacontracts.BillingChargeSourceRecurring
	}
	return kafkacontracts.BillingChargeSourceInitial
}

func intFromMetadata(meta map[string]string, key string) int {
	if meta == nil {
		return 0
	}
	v, err := strconv.Atoi(meta[key])
	if err != nil {
		return 0
	}
	return v
}

func firstNotEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func parseDurationEnv(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		log.Printf("[billing] invalid duration env %s=%q, use fallback %s", key, v, fallback)
		return fallback
	}
	return d
}

func parseRetryScheduleEnv(key string, fallback []time.Duration) []time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parts := strings.Split(v, ",")
	result := make([]time.Duration, 0, len(parts))
	for _, part := range parts {
		d, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil || d <= 0 {
			log.Printf("[billing] invalid retry schedule env %s=%q, use fallback", key, v)
			return fallback
		}
		result = append(result, d)
	}
	if len(result) == 0 {
		return fallback
	}
	return result
}

type yooKassaCreatePaymentRequest struct {
	Amount            yooKassaAmount        `json:"amount"`
	Capture           bool                  `json:"capture"`
	Confirmation      *yooKassaConfirmation `json:"confirmation,omitempty"`
	PaymentMethodID   string                `json:"payment_method_id,omitempty"`
	Description       string                `json:"description,omitempty"`
	SavePaymentMethod bool                  `json:"save_payment_method,omitempty"`
	Metadata          map[string]string     `json:"metadata,omitempty"`
}

type yooKassaAmount struct {
	Value    string `json:"value"`
	Currency string `json:"currency"`
}

type yooKassaConfirmation struct {
	Type      string `json:"type"`
	ReturnURL string `json:"return_url,omitempty"`
}

type yooKassaPaymentResponse struct {
	ID                  string                      `json:"id"`
	Status              string                      `json:"status"`
	Paid                bool                        `json:"paid"`
	Amount              yooKassaAmount              `json:"amount"`
	Metadata            map[string]string           `json:"metadata"`
	Confirmation        yooKassaConfirmationResp    `json:"confirmation"`
	PaymentMethod       yooKassaPaymentMethodRef    `json:"payment_method"`
	CancellationDetails yooKassaCancellationDetails `json:"cancellation_details"`
}

type yooKassaConfirmationResp struct {
	Type            string `json:"type"`
	ConfirmationURL string `json:"confirmation_url"`
}

type yooKassaPaymentMethodRef struct {
	ID    string                    `json:"id"`
	Type  string                    `json:"type"`
	Saved bool                      `json:"saved"`
	Card  yooKassaPaymentMethodCard `json:"card"`
}

type yooKassaPaymentMethodCard struct {
	Last4       string `json:"last4"`
	ExpiryMonth string `json:"expiry_month"`
	ExpiryYear  string `json:"expiry_year"`
}

type yooKassaWebhookNotification struct {
	Type   string                `json:"type"`
	Event  string                `json:"event"`
	Object yooKassaWebhookObject `json:"object"`
}

type yooKassaWebhookObject struct {
	ID                  string                      `json:"id"`
	Status              string                      `json:"status"`
	Paid                bool                        `json:"paid"`
	PaymentMethod       yooKassaPaymentMethodRef    `json:"payment_method"`
	CancellationDetails yooKassaCancellationDetails `json:"cancellation_details"`
}

type yooKassaCancellationDetails struct {
	Reason string `json:"reason"`
	Party  string `json:"party"`
}

func (s *Service) publishBillingEventTx(ctx context.Context, tx pgx.Tx, event any) error {
	key := "billing"
	eventType := "billing.event"

	switch e := event.(type) {
	case *kafkacontracts.BillingPaymentSucceededEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingPaymentCanceledEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingPaymentMethodBoundEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingPaymentMethodUnboundEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingRenewalRetryScheduledEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingGraceStartedEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingAccessExpiredEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	case *kafkacontracts.BillingAutoRenewDisabledEvent:
		key = fmt.Sprint(e.TelegramID)
		eventType = string(e.Type)
	}

	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "billing",
		AggregateID:   key,
		Topic:         commonkafka.TopicBillingEvents,
		MessageKey:    key,
		EventType:     eventType,
		Payload:       event,
	})
}

func (s *Service) publishBillingEvent(ctx context.Context, event any) error {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.publishBillingEventTx(ctx, tx, event); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// notifyCardPaymentUnavailable уведомляет пользователя о временной недоступности
// оплаты картой и возвращает ошибку, обёрнутую в ErrSkip.
//
// Вызывается, когда обращение к YooKassa завершилось ошибкой по ЛЮБОЙ причине
// (пустые креды, API недоступен, сеть, ошибка статуса). Возврат ErrSkip важен:
// он предотвращает повторные попытки consumer'а (иначе пользователь получил бы
// несколько одинаковых уведомлений). Команда уйдёт в DLT для аудита, а денег
// у пользователя не списалось (платёж в YooKassa не создан).
//
// Когда YooKassa снова станет доступна, createYooKassaPayment начнёт возвращать
// успех, и это уведомление само перестанет отправляться — без правок кода.
func (s *Service) notifyCardPaymentUnavailable(ctx context.Context, telegramID int64, cause error) error {
	slog.Error("billing: card payment unavailable",
		"telegram_id", telegramID, "err", cause)

	// ВРЕМЕННО ОТКЛЮЧЕНО: уведомление пользователю о недоступности карты теперь
	// показывает сам бот (с деталями тарифа и фолбэк-ссылкой). Чтобы вернуть
	// отправку из billing — раскомментируй блок ниже.
	//
	// const text = "💳 Оплата картой временно недоступна.\n\n" +
	// 	"Пожалуйста, попробуйте позже или воспользуйтесь другим способом оплаты."
	//
	// if notifyErr := s.publishNotification(ctx, &kafkacontracts.TgNotification{
	// 	TelegramID: telegramID,
	// 	Message:    text,
	// 	Keyboard:   kafkacontracts.TgKeyboardBuyMenu,
	// }); notifyErr != nil {
	// 	slog.Error("billing: failed to send card-unavailable notification",
	// 		"telegram_id", telegramID, "err", notifyErr)
	// }

	// Возврат ErrSkip сохранён: если billing-команда всё же попадёт в очередь,
	// она не будет ретраиться 20 раз, а уйдёт в DLT.
	return fmt.Errorf("%w: card payment unavailable: %w", commonkafka.ErrSkip, cause)
}
