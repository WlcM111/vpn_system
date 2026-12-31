package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"strings"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/webauth"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/google/uuid"
	"github.com/skip2/go-qrcode"
)

func (a *App) handleUpdate(ctx context.Context, update tgbotapi.Update) {
	msg := update.Message
	if msg == nil || msg.Chat == nil {
		return
	}
	// Бот работает только в личном чате с пользователем: Telegram ID чата —
	// это ID покупателя, а состояние (выбранный тариф) принадлежит ему одному.
	// В группе кнопку мог бы нажать другой человек.
	if msg.Chat.Type != "private" || msg.From == nil || msg.From.ID != msg.Chat.ID {
		log.Printf("[tg-bot] ignored update from non-private chat=%d type=%q", msg.Chat.ID, msg.Chat.Type)
		return
	}

	chatID := msg.Chat.ID
	text := strings.TrimSpace(msg.Text)

	leave, verdict := a.gates.enter(chatID)
	if verdict != gatePass {
		if verdict == gateWarn {
			a.sendText(chatID, tooFastText, tgbotapi.ReplyKeyboardMarkup{})
		}
		return
	}
	defer leave()

	// Переход с сайта: до ввода кода на сайте бот не создаёт ни профиль, ни
	// аккаунт (см. handleSiteRequest).
	if arg, ok := strings.CutPrefix(text, "/start "); ok && webauth.IsStartParam(strings.TrimSpace(arg)) {
		log.Printf("[tg-bot] update chat=%d text=%q msg_id=%d", chatID, logText(text), msg.MessageID)
		a.handleSiteRequest(ctx, chatID, msg.From, strings.TrimSpace(arg))
		return
	}

	state, err := a.stateStore.Get(ctx, chatID)
	if err != nil || state == nil {
		log.Printf("[tg-bot] failed to get state chat=%d err=%v", chatID, err)
		state = &ChatState{Step: StepMainMenu}
	}

	username := ""
	if msg.From != nil {
		username = msg.From.UserName
		// Сохраняем ник и имя: без этого связаться с человеком можно только
		// через запрос к API Telegram по каждому пользователю отдельно.
		created := a.rememberUserProfile(ctx, msg.From)
		a.recordSource(ctx, chatID, text, created)
	}

	log.Printf("[tg-bot] update chat=%d user=%s step=%s text=%q msg_id=%d",
		chatID, username, state.Step, logText(text), msg.MessageID)

	if text == "/start" || strings.HasPrefix(text, "/start ") {
		// Deep-link реферала: /start ref_<code>. Фиксируем переход до показа меню.
		if arg := strings.TrimSpace(strings.TrimPrefix(text, "/start")); arg != "" {
			a.handleReferralStartParam(ctx, chatID, arg)
		}
		a.handleStart(ctx, chatID, state)
		return
	}

	if text == btnMainMenu {
		state.Step = StepMainMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendMainMenu(chatID, true)
		return
	}

	// Кнопки, убранные из меню, — только пояснение, без действия.
	if a.handleRemovedButton(ctx, chatID, state, text) {
		return
	}

	// Пункты меню работают на любом шаге: клавиатуру мог заменить другой
	// сервис. Так, после оплаты приходит меню подписки, а шаг ещё «выбор
	// способа оплаты» — и «Получить ссылку» снова предлагала бы платить.
	if isMenuAction(text) {
		a.handleMainMenuChoice(ctx, chatID, state, text)
		return
	}

	// Способ оплаты обрабатывается на любом шаге: кнопка могла прийти со
	// старой клавиатуры или с клавиатуры из сообщения billing об ошибке.
	// Без свежего выбора тарифа счёт не создаётся.
	switch text {
	case btnPayMethodPlatega:
		a.handlePaymentMethodChoice(ctx, chatID, state, kafkacontracts.BillingPaymentProviderPlatega)
		return
	case btnPayMethodYooKassa:
		a.handlePaymentMethodChoice(ctx, chatID, state, kafkacontracts.BillingPaymentProviderYooKassa)
		return
	}

	switch state.Step {
	case StepPaymentMethod:
		a.handlePaymentMethodMenu(ctx, chatID, state, text)
	case StepBuyMenu:
		a.handleBuyMenuChoice(ctx, chatID, state, text)
	case StepServicesMenu:
		a.handleServicesMenuChoice(ctx, chatID, state, text)
	case StepReferralMenu:
		a.handleReferralMenuChoice(ctx, chatID, state, text)
	case StepClientChoice:
		a.handleClientChoice(ctx, chatID, state, text)
	default:
		a.handleMainMenuChoice(ctx, chatID, state, text)
	}
}

func (a *App) handleStart(ctx context.Context, chatID int64, state *ChatState) {
	if !state.WelcomeShown {
		msg := tgbotapi.NewMessage(chatID, welcomeText())
		msg.ParseMode = "Markdown"
		msg.ReplyMarkup = mainMenuKeyboard()
		if _, err := a.bot.Send(msg); err != nil {
			log.Printf("[tg-bot] failed to send welcome: %v", err)
		}

		state.WelcomeShown = true
		state.Step = StepMainMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		return
	}

	state.Step = StepMainMenu
	_ = a.stateStore.Set(ctx, chatID, state)
	a.sendMainMenu(chatID, true)
}

func (a *App) sendMainMenu(chatID int64, withText bool) {
	text := ""
	if withText {
		text = "Главное меню:"
	}
	msg := tgbotapi.NewMessage(chatID, text)
	msg.ReplyMarkup = mainMenuKeyboard()
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] failed to send main menu: %v", err)
	}
}

// isMenuAction — кнопки, у которых одно значение в любом разделе.
func isMenuAction(text string) bool {
	switch text {
	case btnBuySubscription, btnMySubscription, btnTrial, btnConnect, btnDownloadVPN, btnSupport,
		btnDevices, btnGetConfig, btnRotateToken, btnServicesInfo, btnReferral, btnClientHapp, btnClientXray:
		return true
	}
	return false
}

func (a *App) handleMainMenuChoice(ctx context.Context, chatID int64, state *ChatState, text string) {
	switch text {
	case btnBuySubscription:
		state.Step = StepBuyMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendText(chatID, bonusBanner(a.bonusOffer(ctx, chatID))+"Выбери действие в разделе оплаты 👇", buyMenuKeyboard())

	case btnMySubscription:
		a.handleMySubscription(ctx, chatID, state)

	case btnTrial:
		a.handleStartTrial(ctx, chatID, state)

	// «Скачать приложение» — прежнее название этой кнопки: она осталась на
	// старых клавиатурах.
	case btnConnect, btnDownloadVPN:
		a.handleConnect(ctx, chatID, state)

	case btnDevices:
		a.handleDevices(ctx, chatID, state)

	case btnSupport:
		a.handleSupport(ctx, chatID, state)

	case btnGetConfig:
		a.handleGetConfig(ctx, chatID, state)

	// Кнопки прежнего меню выбора приложения.
	case btnClientHapp, btnClientXray:
		a.handleClientChoice(ctx, chatID, state, text)

	case btnRotateToken:
		a.handleRotateToken(ctx, chatID, state)

	case btnServicesInfo:
		a.handleServicesInfo(ctx, chatID, state)

	case btnReferral:
		a.handleReferralMenu(ctx, chatID, state)

	default:
		// Любое непонятное сообщение — возвращаем пользователя в главное меню.
		state.Step = StepMainMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendMainMenu(chatID, true)
	}
}

func (a *App) handleBuyMenuChoice(ctx context.Context, chatID int64, state *ChatState, text string) {
	// Подписи кнопок тарифов содержат цену (labelMonthly и т.п.), поэтому
	// сравниваем именно с ними. После выбора тарифа — выбор способа оплаты.
	if p, ok := planByButton(text); ok {
		a.handlePlanSelected(ctx, chatID, state, p)
		return
	}
	switch text {
	case btnBack:
		state.Step = StepMainMenu
		_ = a.stateStore.Set(ctx, chatID, state)
		a.sendMainMenu(chatID, true)
	default:
		a.sendText(chatID, "Выбери тариф 👇", buyMenuKeyboard())
	}
}

// handleCreateCryptoCheckout публикует команду в crypto.commands и сообщает пользователю,
// что готовится ссылка оплаты. Дальше бот ничего не делает — ссылку пользователю пришлёт
// crypto-billing-service через outbox → tg.notifications.
//
// В отличие от оплаты по тарифу (handlePaymentMethodChoice), тут нет mock-режима: симуляция
// крипто-платежа сложна (нет фиатного "симулировать списание"), и в dev-режиме
// без Kafka криптокнопки просто отдают сообщение об этом.
func (a *App) handleCreateCryptoCheckout(
	ctx context.Context,
	chatID int64,
	state *ChatState,
	planCode kafkacontracts.PlanCode,
) {
	slog.Info("tg-bot action",
		"action", "create_crypto_checkout",
		"chat_id", chatID,
		"plan", planCode,
	)

	state.Step = StepBuyMenu
	_ = a.stateStore.Set(ctx, chatID, state)

	if !a.kafkaEnabled() {
		a.sendText(chatID,
			"Криптоплатежи доступны только при включённой Kafka. В mock-режиме не поддерживаются.",
			buyMenuKeyboard())
		return
	}

	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	cmd := &kafkacontracts.CreateCryptoCheckoutCommand{
		Type:       kafkacontracts.CryptoCommandCreateCheckout,
		CommandID:  uuid.NewString(),
		TelegramID: accountID,
		PlanCode:   planCode,
		// Asset пустой — сервис подставит CRYPTOBOT_DEFAULT_ASSET (USDT по умолчанию).
		// В будущем тут можно добавить под-меню выбора актива.
	}

	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := a.publisher().PublishJSON(opCtx, commonkafka.TopicCryptoCommands, fmt.Sprint(accountID), cmd); err != nil {
		slog.Error("tg-bot publish create crypto checkout failed", "err", err)
		a.sendText(chatID,
			"Не удалось начать оплату криптой. Попробуй чуть позже или выбери оплату картой.",
			buyMenuKeyboard())
		return
	}

	a.sendText(chatID,
		"Готовлю счёт на оплату криптой. Сейчас пришлю ссылку отдельным сообщением 👌",
		buyMenuKeyboard())
}

func (a *App) publishSubscriptionCommand(ctx context.Context, accountID int64, cmd any) error {
	if !a.kafkaEnabled() {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	return a.publisher().PublishJSON(opCtx, commonkafka.TopicSubscriptionCommands, fmt.Sprint(accountID), cmd)
}

func (a *App) sendText(chatID int64, text string, keyboard tgbotapi.ReplyKeyboardMarkup) {
	msg := tgbotapi.NewMessage(chatID, text)
	if len(keyboard.Keyboard) > 0 {
		msg.ReplyMarkup = keyboard
	}
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] failed to send message: %v", err)
	}
}

func (a *App) handleBindCard(ctx context.Context, chatID int64, state *ChatState) {
	log.Printf("[tg-bot] action=bind_card chat=%d", chatID)

	state.Step = StepBuyMenu
	_ = a.stateStore.Set(ctx, chatID, state)

	if !a.kafkaEnabled() {
		url, err := a.backend.BindCard(ctx, chatID)
		if err != nil {
			log.Printf("[tg-bot] mock BindCard error: %v", err)
			a.sendText(chatID, "Не удалось начать привязку карты.", buyMenuKeyboard())
			return
		}

		a.sendText(
			chatID,
			"MOCK-режим: карта считается привязанной.\n\nСсылка:\n"+url,
			buyMenuKeyboard(),
		)
		return
	}

	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	cmd := &kafkacontracts.BindCardCommand{
		Type:       kafkacontracts.BillingCommandBindCard,
		CommandID:  uuid.NewString(),
		TelegramID: accountID,
	}

	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := a.publisher().PublishJSON(opCtx, commonkafka.TopicBillingCommands, fmt.Sprint(accountID), cmd); err != nil {
		log.Printf("[tg-bot] publish bind card command error: %v", err)
		a.sendText(chatID, "Не удалось начать привязку карты.", buyMenuKeyboard())
		return
	}

	a.sendText(chatID, "Готовлю ссылку для привязки карты. Сейчас пришлю её отдельным сообщением 👌", buyMenuKeyboard())
}

func (a *App) handleUnbindCard(ctx context.Context, chatID int64, state *ChatState) {
	log.Printf("[tg-bot] action=unbind_card chat=%d", chatID)

	state.Step = StepBuyMenu
	_ = a.stateStore.Set(ctx, chatID, state)

	if !a.kafkaEnabled() {
		if err := a.backend.UnbindCard(ctx, chatID); err != nil {
			log.Printf("[tg-bot] mock UnbindCard error: %v", err)
			a.sendText(chatID, "Не удалось отвязать карту.", buyMenuKeyboard())
			return
		}

		a.sendText(chatID, "✅ MOCK-режим: карта отвязана.", buyMenuKeyboard())
		return
	}

	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	cmd := &kafkacontracts.UnbindCardCommand{
		Type:       kafkacontracts.BillingCommandUnbindCard,
		CommandID:  uuid.NewString(),
		TelegramID: accountID,
	}

	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := a.publisher().PublishJSON(opCtx, commonkafka.TopicBillingCommands, fmt.Sprint(accountID), cmd); err != nil {
		log.Printf("[tg-bot] publish unbind card command error: %v", err)
		a.sendText(chatID, "Не удалось отправить запрос на отвязку карты.", buyMenuKeyboard())
		return
	}

	a.sendText(chatID, "Запрос на отвязку карты отправлен. Подтверждение придет отдельным сообщением.", buyMenuKeyboard())
}

func (a *App) handleMySubscription(ctx context.Context, chatID int64, state *ChatState) {
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}

	if a.kafkaEnabled() {
		accountID, ok := a.account(ctx, chatID)
		if !ok {
			return
		}
		cmd := &kafkacontracts.GetStatusCommand{
			Type:       kafkacontracts.SubscriptionCommandGetStatus,
			CommandID:  uuid.NewString(),
			TelegramID: accountID,
		}

		if err := a.publishSubscriptionCommand(ctx, accountID, cmd); err != nil {
			log.Printf("[tg-bot] publish get_status error: %v", err)
			a.sendText(chatID, "Не удалось запросить статус подписки 😔\nПопробуй позже.", mainMenuKeyboard())
			return
		}

		a.sendText(chatID, "Запрашиваю статус подписки, подожди немного 👌", mainMenuWithBackKeyboard())
		return
	}

	info, err := a.backend.GetSubscriptionStatus(ctx, chatID)
	if err != nil {
		log.Printf("[tg-bot] GetSubscriptionStatus error: %v", err)
		a.sendText(chatID, "😔 Сейчас не получается получить статус подписки.\nПопробуй позже.", mainMenuKeyboard())
		return
	}

	switch info.Status {
	case StatusNone:
		a.sendText(chatID, "Пока у тебя нет активной подписки.", trialOrBuyKeyboard())
	case StatusTrial, StatusActive:
		a.sendText(chatID, "Подписка активна. Нажми «🔗 Получить ссылку доступа».", mySubKeyboardWithConfig())
	default:
		a.sendText(chatID, "Подписка истекла.", trialOrBuyKeyboard())
	}
}

func (a *App) handleStartTrial(ctx context.Context, chatID int64, state *ChatState) {
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}

	if a.kafkaEnabled() {
		accountID, ok := a.account(ctx, chatID)
		if !ok {
			return
		}
		cmd := &kafkacontracts.StartTrialCommand{
			Type:       kafkacontracts.SubscriptionCommandStartTrial,
			CommandID:  uuid.NewString(),
			TelegramID: accountID,
		}

		if err := a.publishSubscriptionCommand(ctx, accountID, cmd); err != nil {
			log.Printf("[tg-bot] publish start_trial error: %v", err)
			a.sendText(chatID, "Сейчас не получается оформить пробный период 😔", mainMenuKeyboard())
			return
		}

		a.sendText(chatID, "Запускаю пробный период, подожди немного 👌", mainMenuWithBackKeyboard())
		return
	}

	info, err := a.backend.StartTrial(ctx, chatID)
	if err != nil {
		log.Printf("[tg-bot] StartTrial error: %v", err)
		a.sendText(chatID, "Сейчас не получается оформить пробный период 😔", mainMenuKeyboard())
		return
	}

	if info.TrialUsed && info.Status != StatusTrial {
		a.sendText(chatID, "Похоже, триал уже использован.", trialOrBuyKeyboard())
		return
	}

	if err := a.sendSubscriptionLinksForUser(ctx, chatID); err != nil {
		log.Printf("[tg-bot] failed to send subscription link after trial: %v", err)
	}
}

func (a *App) handleSupport(_ context.Context, chatID int64, _ *ChatState) {
	a.sendText(chatID, supportText(), mainMenuWithBackKeyboard())
}

// handleGetConfig присылает личную ссылку. Приложение по ней определяется
// автоматически; пошаговый импорт — под кнопкой «Подключиться».
func (a *App) handleGetConfig(ctx context.Context, chatID int64, state *ChatState) {
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	if a.requestLink(ctx, chatID, "") && a.kafkaEnabled() {
		a.sendText(chatID, "Готовлю вашу ссылку, секунду 👌", mainMenuWithBackKeyboard())
	}
}

// handleClientChoice — кнопки «Happ / Incy» и «v2RayTun / Streisand» на старых
// клавиатурах: ссылка приходит в том же виде, что и раньше.
func (a *App) handleClientChoice(ctx context.Context, chatID int64, state *ChatState, text string) {
	var group string
	switch text {
	case btnClientHapp:
		group = "happ"
	case btnClientXray:
		group = "xray"
	default:
		a.handleMainMenuChoice(ctx, chatID, state, text)
		return
	}
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	if a.requestLink(ctx, chatID, group) && a.kafkaEnabled() {
		a.sendText(chatID, "Готовлю вашу ссылку, секунду 👌", mainMenuWithBackKeyboard())
	}
}

// handleRotateToken запрашивает перевыпуск ссылки подписки.
// Нужен, если ссылка попала не в те руки: старая сразу перестаёт работать.
func (a *App) handleRotateToken(ctx context.Context, chatID int64, state *ChatState) {
	if !a.kafkaEnabled() {
		a.sendText(chatID, "Сейчас не получается перевыпустить ссылку 😔 Попробуйте позже.", mainMenuWithBackKeyboard())
		return
	}

	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	cmd := &kafkacontracts.RotateTokenCommand{
		Type:       kafkacontracts.SubscriptionCommandRotateToken,
		CommandID:  uuid.NewString(),
		TelegramID: accountID,
		Reason:     "user_request",
	}

	if err := a.publishSubscriptionCommand(ctx, accountID, cmd); err != nil {
		log.Printf("[tg-bot] publish rotate_token error: %v", err)
		a.sendText(chatID, "Сейчас не получается перевыпустить ссылку 😔 Попробуйте позже.", mainMenuWithBackKeyboard())
		return
	}

	a.sendText(chatID,
		"🔑 Выпускаю новую ссылку, секунду…\n\n"+
			"После этого старая ссылка перестанет работать — не забудьте обновить подписку в приложении.",
		mainMenuWithBackKeyboard())
}

// sendMarkdown отправляет сообщение с Markdown-разметкой и клавиатурой.
func (a *App) sendMarkdown(chatID int64, text string, keyboard tgbotapi.ReplyKeyboardMarkup) {
	msg := tgbotapi.NewMessage(chatID, text)
	msg.ParseMode = "Markdown"
	msg.ReplyMarkup = keyboard
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] send markdown message failed: %v", err)
	}
}

func (a *App) sendSubscriptionLinksForUser(ctx context.Context, chatID int64) error {
	links, err := a.backend.GetSubscriptionLinks(ctx, chatID)
	if err != nil {
		if errors.Is(err, ErrNoActiveSubscription) {
			a.sendText(
				chatID,
				"Похоже, у тебя нет активного пробного периода или подписки.\nСначала активируй доступ, потом запроси ссылку.",
				trialOrBuyKeyboard(),
			)
			return nil
		}
		a.sendText(chatID, "Сейчас не получается сформировать ссылку доступа.", mainMenuWithBackKeyboard())
		return err
	}

	var sb strings.Builder
	sb.WriteString("🎉 Вот твоя ссылка доступа для настройки приложения:\n\n")
	for _, link := range links {
		exp := "не ограничен"
		if link.ExpiresAt != nil {
			exp = formatDate(link.ExpiresAt)
		}

		sb.WriteString("*" + link.Title + "*\n")
		sb.WriteString("`" + link.URL + "`\n")
		sb.WriteString("Срок действия: *" + exp + "*\n\n")
	}
	sb.WriteString("1️⃣ Скопируй ссылку целиком.\n")
	sb.WriteString("2️⃣ Открой приложение *Happ*.\n")
	sb.WriteString("3️⃣ Выбери импорт по ссылке (*Enter link* или *Import from clipboard*).\n")
	sb.WriteString("4️⃣ Вставь ссылку и подтверди.\n\n")
	sb.WriteString("⚠️ Не передавай ссылку другим людям: она привязана к твоей подписке.")

	msg := tgbotapi.NewMessage(chatID, sb.String())
	msg.ParseMode = "Markdown"
	msg.ReplyMarkup = mainMenuWithBackKeyboard()
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] failed to send subscription links: %v", err)
	}

	if len(links) > 0 {
		if png, err := qrcode.Encode(links[0].URL, qrcode.Medium, 256); err == nil {
			photo := tgbotapi.NewPhoto(chatID, tgbotapi.FileBytes{
				Name:  "subscription-qr.png",
				Bytes: png,
			})
			photo.Caption = "QR-код для быстрой настройки."
			if _, err := a.bot.Send(photo); err != nil {
				log.Printf("[tg-bot] failed to send qr: %v", err)
			}
		} else {
			log.Printf("[tg-bot] failed to generate qr: %v", err)
		}
	}

	a.sendText(chatID, "Если что-то не получается — напиши в поддержку 👇", mainMenuWithBackKeyboard())
	return nil
}
