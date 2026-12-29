package tg_bot_gateway

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/plans"
	"vpn-platform/internal/promo"

	"github.com/google/uuid"
)

// ============================================================================
// Оплата: тариф → способ оплаты → счёт.
//
// После выбора тарифа бот показывает ровно два способа оплаты:
//   «Способ 1 - рекомендуемый» — Platega;
//   «Способ 2»                 — YooKassa.
// Внешний счёт создаётся только после явного выбора способа (billing получает
// команду с payment_provider). Цена в команде не передаётся: billing берёт её
// из своего тарифа (доверенный сервер). Бот секретов провайдеров не хранит.
//
// Способ, который сейчас не принимает оплату (PLATEGA_ENABLED=false или нет
// ID мерчанта; YOOKASSA_CHECKOUT_ENABLED=false), остаётся в меню, но при
// выборе бот сразу отвечает, что платежи этим способом пока недоступны, и
// команду в billing не отправляет.
// ============================================================================

const (
	// pendingPlanTTL — сколько живёт выбор тарифа перед выбором способа
	// оплаты. Нажатие на способ оплаты позже просит выбрать тариф заново.
	pendingPlanTTL = 30 * time.Minute
	// checkoutDebounce — повторное нажатие того же способа на тот же тариф в
	// течение этого времени не отправляет новую команду.
	checkoutDebounce = 10 * time.Second
	// paymentReturnURL — куда вернуть покупателя после оплаты (в бота).
	// Возврат оплату не подтверждает: подтверждение — только от провайдера.
	paymentReturnURL = "https://t.me/vpn_house_bot"
)

func findPlan(code string) (plans.Plan, bool) { return plans.Find(code) }

// planByButton — тариф по подписи кнопки (подпись содержит текущую цену:
// кнопка со старой ценой из старой клавиатуры тариф не выберет).
func planByButton(text string) (plans.Plan, bool) {
	for _, p := range plans.All() {
		if text == planLabel(p.Code) {
			return p, true
		}
	}
	return plans.Plan{}, false
}

func paymentMethodPrompt(p plans.Plan, bonus *promo.Promo) string {
	return fmt.Sprintf("Тариф: %s — %s ₽.\n%s\nВыберите способ оплаты 👇", p.Title, p.PriceRUB, bonusLine(bonus, p.Code))
}

// isPlategaConfigured проверяет, задан ли PLATEGA_MERCHANT_ID в формате
// валидного UUID и не выключен ли способ явно через PLATEGA_ENABLED=false.
// Если переменная не вставлена или пуста, при выборе первого способа бот
// сразу сообщает о временной недоступности и рекомендует «Способ 2», а после
// задания переменной и пересоздания контейнера бота сообщение исчезает.
//
// API-ключ (PLATEGA_SECRET) боту не передаётся: счета создаёт billing, и если
// ключ не задан или ключи неверны, billing сам отвечает пользователю, что
// «Способ 1» недоступен, и предлагает «Способ 2».
func isPlategaConfigured() bool {
	if enabled := strings.ToLower(strings.TrimSpace(os.Getenv("PLATEGA_ENABLED"))); enabled == "false" || enabled == "0" || enabled == "no" {
		return false
	}
	merchant := strings.TrimSpace(os.Getenv("PLATEGA_MERCHANT_ID"))
	if merchant == "" {
		return false
	}
	parsed, err := uuid.Parse(merchant)
	if err != nil || parsed == uuid.Nil {
		return false
	}
	return true
}

// isYooKassaCheckoutEnabled — принимает ли сейчас оплату «Способ 2».
// YOOKASSA_CHECKOUT_ENABLED=false (0, no) временно выключает его; пустое
// значение — способ включён. Ключи YooKassa боту не передаются: если они не
// заданы, billing сам сообщит о недоступности способа.
func isYooKassaCheckoutEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("YOOKASSA_CHECKOUT_ENABLED"))) {
	case "false", "0", "no":
		return false
	}
	return true
}

// paymentsUnavailableText — оба способа сейчас не принимают оплату.
const paymentsUnavailableText = "Платежи пока недоступны. Попробуйте, пожалуйста, позже 🙏"

// methodUnavailableText — ответ на выбор способа, который сейчас не
// принимает оплату: другой способ предлагается, только если он доступен.
func methodUnavailableText(provider kafkacontracts.BillingPaymentProvider) string {
	if provider == kafkacontracts.BillingPaymentProviderYooKassa {
		if isPlategaConfigured() {
			return "Платежи через «Способ 2» пока недоступны.\nРекомендуем выбрать «Способ 1 - рекомендуемый» 👇"
		}
		return paymentsUnavailableText
	}
	if isYooKassaCheckoutEnabled() {
		return "Способ оплаты «Способ 1 - рекомендуемый» сейчас недоступен.\nРекомендуем выбрать «Способ 2» 👇"
	}
	return paymentsUnavailableText
}

// handlePlanSelected — пользователь выбрал тариф: запоминаем его и предлагаем
// два способа оплаты. Счёт ещё не создаётся.
func (a *App) handlePlanSelected(ctx context.Context, chatID int64, state *ChatState, p plans.Plan) {
	now := time.Now().UTC()
	state.Step = StepPaymentMethod
	state.PendingPlan = string(p.Code)
	state.PendingPlanAt = &now
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	a.sendText(chatID, paymentMethodPrompt(p, a.bonusOffer(ctx, chatID)), paymentMethodKeyboard())
}

// handlePaymentMethodMenu — сообщения на шаге выбора способа оплаты, кроме
// самих способов (их обрабатывает handlePaymentMethodChoice).
func (a *App) handlePaymentMethodMenu(ctx context.Context, chatID int64, state *ChatState, text string) {
	if text == btnBack {
		state.Step = StepBuyMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendText(chatID, "Выбери тариф 👇", buyMenuKeyboard())
		return
	}
	if p, ok := planByButton(text); ok {
		a.handlePlanSelected(ctx, chatID, state, p)
		return
	}
	if p, ok := a.freshPendingPlan(state); ok {
		a.sendText(chatID, paymentMethodPrompt(p, a.bonusOffer(ctx, chatID)), paymentMethodKeyboard())
		return
	}
	a.resetToTariffs(ctx, chatID, state, "Выбери тариф 👇")
}

// freshPendingPlan — выбранный тариф, если выбор ещё не устарел.
func (a *App) freshPendingPlan(state *ChatState) (plans.Plan, bool) {
	if state.PendingPlan == "" || state.PendingPlanAt == nil {
		return plans.Plan{}, false
	}
	if time.Since(*state.PendingPlanAt) > pendingPlanTTL {
		return plans.Plan{}, false
	}
	return findPlan(state.PendingPlan)
}

func (a *App) resetToTariffs(ctx context.Context, chatID int64, state *ChatState, text string) {
	state.Step = StepBuyMenu
	state.PendingPlan = ""
	state.PendingPlanAt = nil
	_ = a.stateStore.Set(ctx, chatID, state)
	a.sendText(chatID, text, buyMenuKeyboard())
}

// handlePaymentMethodChoice — нажат «Способ 1 - рекомендуемый» или «Способ 2».
// Кнопка могла прийти и со старой клавиатуры: тогда без выбранного (или со
// слишком старым) тарифом счёт не создаётся — бот просит выбрать тариф.
func (a *App) handlePaymentMethodChoice(ctx context.Context, chatID int64, state *ChatState, provider kafkacontracts.BillingPaymentProvider) {
	p, ok := a.freshPendingPlan(state)
	if !ok {
		a.resetToTariffs(ctx, chatID, state, "Выбор тарифа устарел — выберите тариф заново 👇")
		return
	}
	if provider == kafkacontracts.BillingPaymentProviderPlatega && !isPlategaConfigured() {
		slog.Info("tg-bot platega method unavailable: env vars not configured", "chat_id", chatID, "plan", p.Code)
		a.sendText(chatID, methodUnavailableText(provider), paymentMethodKeyboard())
		return
	}
	if provider == kafkacontracts.BillingPaymentProviderYooKassa && !isYooKassaCheckoutEnabled() {
		slog.Info("tg-bot yookassa method unavailable: disabled by YOOKASSA_CHECKOUT_ENABLED", "chat_id", chatID, "plan", p.Code)
		a.sendText(chatID, methodUnavailableText(provider), paymentMethodKeyboard())
		return
	}

	label := btnPayMethodPlatega
	if provider == kafkacontracts.BillingPaymentProviderYooKassa {
		label = btnPayMethodYooKassa
	}

	now := time.Now().UTC()
	key := string(p.Code) + ":" + string(provider)
	if state.LastCheckoutKey == key && state.LastCheckoutAt != nil && now.Sub(*state.LastCheckoutAt) < checkoutDebounce {
		a.sendText(chatID, "Запрос уже отправлен — ссылка на оплату придёт отдельным сообщением 👌", paymentMethodKeyboard())
		return
	}

	slog.Info("tg-bot action", "action", "create_checkout", "chat_id", chatID, "plan", p.Code, "provider", provider)

	if !a.kafkaEnabled() {
		// Локальный mock-режим (в production запрещён в NewApp).
		if _, err := a.backend.ApplyPaidSubscription(ctx, chatID, p.Days); err != nil {
			log.Printf("[tg-bot] mock ApplyPaidSubscription error: %v", err)
			a.sendText(chatID, "Не удалось симулировать оплату в mock-режиме.", buyMenuKeyboard())
			return
		}
		state.Step = StepMainMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendText(chatID, "✅ Подписка активирована.\nСейчас пришлю ссылку доступа.", mainMenuWithBackKeyboard())
		if err := a.sendSubscriptionLinksForUser(ctx, chatID); err != nil {
			log.Printf("[tg-bot] send links after mock payment error: %v", err)
		}
		return
	}

	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	cmd := &kafkacontracts.CreateSubscriptionCheckoutCommand{
		Type:       kafkacontracts.BillingCommandCreateSubscriptionCheckout,
		CommandID:  uuid.NewString(),
		TelegramID: accountID,
		PlanCode:   p.Code,
		Channel:    kafkacontracts.CheckoutChannelBot,
		// Автосписаний нет: способ оплаты не сохраняется.
		SavePaymentMethod: false,
		ReturnURL:         paymentReturnURL,
		PaymentProvider:   provider,
	}
	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := a.publishBilling(opCtx, accountID, cmd); err != nil {
		log.Printf("[tg-bot] publish create checkout command error: %v", err)
		a.sendText(chatID, "Не удалось начать оплату. Попробуйте ещё раз или выберите другой способ 👇", paymentMethodKeyboard())
		return
	}

	state.Step = StepPaymentMethod
	state.LastCheckoutKey = key
	state.LastCheckoutAt = &now
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	a.sendText(chatID, "Готовлю ссылку на оплату — "+label+". Пришлю её отдельным сообщением 👌", paymentMethodKeyboard())
}

// publishBilling отправляет команду в billing.commands (ключ — номер аккаунта,
// чтобы команды одного пользователя обрабатывались по порядку).
func (a *App) publishBilling(ctx context.Context, accountID int64, cmd any) error {
	return a.publisher().PublishJSON(ctx, commonkafka.TopicBillingCommands, fmt.Sprint(accountID), cmd)
}

func (a *App) publisher() jsonPublisher {
	if a.commandPublisher != nil {
		return a.commandPublisher
	}
	return a.kafkaProducer
}

// handleRemovedButton — нажатие на кнопку, которой больше нет в меню
// (сообщение со старой клавиатурой). Никаких действий не выполняется —
// только пояснение и актуальное меню.
func (a *App) handleRemovedButton(ctx context.Context, chatID int64, state *ChatState, text string) bool {
	var reply string
	switch text {
	case btnCancelSub:
		reply = "Автоматических списаний нет — подписка оплачивается разово и просто закончится в дату окончания. Отменять ничего не нужно.\n\nСрок подписки — в разделе «📦 Моя подписка»."
	case btnBindCard, btnUnbindCard:
		reply = "Привязка карты не используется: каждая оплата разовая, данные карты не сохраняются, автосписаний нет."
	default:
		return false
	}
	state.Step = StepMainMenu
	_ = a.stateStore.Set(ctx, chatID, state)
	a.sendText(chatID, reply, mainMenuKeyboard())
	return true
}
