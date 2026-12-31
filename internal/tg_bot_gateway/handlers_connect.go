package tg_bot_gateway

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	"vpn-platform/internal/clients"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/webauth"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/google/uuid"
)

// ============================================================================
// Подключение: устройство → приложение → «Подключить».
//
// Каталог приложений общий с сайтом (internal/clients). «Подключить» открывает
// страницу сайта: Telegram не запускает ссылки вида v2rage:// и incy://, а
// страница открывает приложение по нажатию, а если оно не открылось — даёт
// скопировать ссылку, показать QR-код и пройти импорт по шагам. Личной ссылки
// в адресе кнопки нет, там запечатанный билет (webauth.Ticket).
//
// Экраны сменяют друг друга в одном сообщении. Данные кнопки:
//   c               выбор устройства
//   c:d:<устр>      рекомендованное приложение
//   c:a:<устр>:<п>  конкретное приложение
//   c:o:<устр>      другие приложения
//   c:r             смена региона App Store
//   c:l:<п>         ссылка для ручного импорта
//   a:<действие>    kafkacontracts.TgAction и локальные действия ниже
//   d…              управление устройствами (handlers_devices.go)
// ============================================================================

const (
	cbConnect = "c"
	cbAction  = "a:"

	actionTrial  kafkacontracts.TgAction = "trial"
	actionTipsOn kafkacontracts.TgAction = "tips_on"
)

// screen — текст и inline-кнопки. mode — разметка текста; пусто — Markdown.
type screen struct {
	text string
	mode string
	rows [][]tgbotapi.InlineKeyboardButton
}

func (s *screen) parseMode() string {
	if s.mode != "" {
		return s.mode
	}
	return "Markdown"
}

func (s *screen) row(b ...tgbotapi.InlineKeyboardButton) { s.rows = append(s.rows, b) }

func dataButton(text, data string) tgbotapi.InlineKeyboardButton {
	return tgbotapi.NewInlineKeyboardButtonData(text, data)
}

func urlButton(text, url string) tgbotapi.InlineKeyboardButton {
	return tgbotapi.NewInlineKeyboardButtonURL(text, url)
}

func actionButton(text string, action kafkacontracts.TgAction) tgbotapi.InlineKeyboardButton {
	return dataButton(text, cbAction+string(action))
}

var platformIcons = map[clients.Platform]string{
	clients.IOS: "📱", clients.Android: "🤖", clients.Windows: "🪟", clients.MacOS: "🍎", clients.Linux: "🐧",
}

func platformTitle(p clients.Platform) string {
	for _, x := range clients.Platforms {
		if x.ID == p {
			return platformIcons[p] + " " + x.Title
		}
	}
	return ""
}

func connectDevicesScreen() screen {
	s := screen{text: "📲 *Подключение*\n\nНа каком устройстве будете пользоваться VPN?"}
	var row []tgbotapi.InlineKeyboardButton
	for _, p := range clients.Platforms {
		row = append(row, dataButton(platformTitle(p.ID), "c:d:"+string(p.ID)))
		if len(row) == 2 {
			s.row(row...)
			row = nil
		}
	}
	if len(row) > 0 {
		s.row(row...)
	}
	return s
}

// connectAppScreen — карточка приложения. connectURL пуст, если сайт не
// настроен: тогда «Подключить» присылает ссылку и шаги импорта в чат.
func connectAppScreen(p clients.Platform, o clients.Offer, access accessState, connectURL string) screen {
	app, _ := clients.Lookup(o.App)
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s → *%s*\n\n", platformTitle(p), app.Name)
	if o.Note != "" {
		fmt.Fprintf(&sb, "ℹ️ %s\n\n", o.Note)
	}

	var s screen
	if o.InstallURL != "" {
		s.row(urlButton("⬇️ Установить: "+o.Store, o.InstallURL))
	}
	if !access.Active {
		sb.WriteString("Установите приложение, а затем откройте доступ — без него подключиться нельзя.")
		if !access.TrialUsed {
			s.row(actionButton("✨ Начать пробный период", actionTrial))
		}
		s.row(actionButton("💳 Выбрать тариф", kafkacontracts.TgActionBuy))
	} else {
		steps := []string{"Установите приложение.", "Вернитесь сюда и нажмите «Подключить»."}
		if o.InstallURL == "" {
			steps = []string{"Нажмите «Подключить»."}
		}
		if app.DirectImport(p) && connectURL != "" {
			steps = append(steps, "Подтвердите добавление подписки в приложении и включите VPN.")
		} else {
			steps = append(steps, "Добавьте подписку по шагам и включите VPN.")
		}
		for i, step := range steps {
			fmt.Fprintf(&sb, "%d. %s\n", i+1, step)
		}
		fmt.Fprintf(&sb, "\n%s уже установлен? Сразу нажимайте «Подключить». Стоит другое приложение? Выберите его в «Других приложениях»: кнопка открывает только выбранное.", app.Name)
		if connectURL != "" {
			s.row(urlButton("🔌 Подключить", connectURL))
			s.row(dataButton("📋 Добавить вручную", "c:l:"+o.App))
		} else {
			s.row(dataButton("🔌 Подключить", "c:l:"+o.App))
		}
	}
	s.row(dataButton("Другие приложения", "c:o:"+string(p)), dataButton("‹ Другое устройство", cbConnect))
	s.text = sb.String()
	return s
}

func connectOthersScreen(p clients.Platform) screen {
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s\n\nС House VPN работают эти приложения. Выберите то, что уже стоит, или установите любое одно:\n\n", platformTitle(p))
	var s screen
	foreign := false
	for _, o := range clients.Offers(p) {
		app, _ := clients.Lookup(o.App)
		sb.WriteString("• *" + app.Name + "*")
		switch {
		case o.Recommended:
			sb.WriteString(" — рекомендуем")
		case o.ForeignStore:
			sb.WriteString(" — нет в российском App Store")
		case o.InstallURL == "":
			sb.WriteString(" — если уже установлен")
		}
		sb.WriteString("\n")
		foreign = foreign || o.ForeignStore
		s.row(dataButton(app.Name, "c:a:"+string(p)+":"+o.App))
	}
	if foreign {
		sb.WriteString("\n" + clients.AppleRegionGuide().Avoid)
		s.row(dataButton("🌍 Как сменить страну App Store", "c:r"))
	}
	s.row(dataButton("‹ Назад", "c:d:"+string(p)))
	s.text = sb.String()
	return s
}

func connectRegionScreen() screen {
	g := clients.AppleRegionGuide()
	var sb strings.Builder
	sb.WriteString("🌍 *Как сменить страну Аккаунта Apple*\n\n" + g.Avoid + "\n\n*Сначала проверьте*\n")
	for _, x := range g.Before {
		sb.WriteString("• " + x + "\n")
	}
	sb.WriteString("\n*На iPhone или iPad*\n")
	for i, x := range g.Steps {
		fmt.Fprintf(&sb, "%d. %s\n", i+1, x)
	}
	sb.WriteString("\n*После смены*\n")
	for _, x := range g.After {
		sb.WriteString("• " + x + "\n")
	}
	var s screen
	s.text = strings.TrimSpace(sb.String())
	s.row(urlButton("Инструкция Apple", g.Source))
	s.row(dataButton("‹ К приложениям", "c:o:"+string(clients.IOS)))
	return s
}

// handleConnect открывает выбор устройства новым сообщением.
func (a *App) handleConnect(ctx context.Context, chatID int64, state *ChatState) {
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	a.sendScreen(chatID, connectDevicesScreen())
}

// connectScreen строит экран по данным кнопки. false — кнопка неизвестна.
func (a *App) connectScreen(ctx context.Context, accountID int64, data string) (screen, bool) {
	parts := strings.Split(data, ":")
	if data == cbConnect {
		return connectDevicesScreen(), true
	}
	if data == "c:r" {
		return connectRegionScreen(), true
	}
	if len(parts) < 3 {
		return screen{}, false
	}
	p, ok := clients.ParsePlatform(parts[2])
	if !ok {
		return screen{}, false
	}
	switch {
	case parts[1] == "o" && len(parts) == 3:
		return connectOthersScreen(p), true
	case parts[1] == "d" && len(parts) == 3:
		return a.appScreen(ctx, accountID, p, clients.Offers(p)[0]), true
	case parts[1] == "a" && len(parts) == 4:
		if o, ok := clients.FindOffer(p, parts[3]); ok {
			return a.appScreen(ctx, accountID, p, o), true
		}
	}
	return screen{}, false
}

func (a *App) appScreen(ctx context.Context, accountID int64, p clients.Platform, o clients.Offer) screen {
	connectURL := ""
	if a.site != nil {
		var err error
		connectURL, err = a.site.keys.ConnectURL(a.site.publicURL,
			webauth.Ticket{AccountID: accountID, Platform: string(p), Client: o.App, IssuedAt: time.Now().UTC()})
		if err != nil {
			slog.Error("tg-bot: seal connect ticket failed", "err", err)
		}
	}
	return connectAppScreen(p, o, a.loadAccess(ctx, accountID), connectURL)
}

// requestLink просит user-subscription прислать ссылку. client — ключ
// приложения из каталога; пусто — ссылка без привязки к приложению.
func (a *App) requestLink(ctx context.Context, chatID int64, client string) bool {
	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return false
	}
	if !a.kafkaEnabled() {
		if err := a.sendSubscriptionLinksForUser(ctx, chatID); err != nil {
			log.Printf("[tg-bot] sendSubscriptionLinksForUser error: %v", err)
		}
		return true
	}
	cmd := &kafkacontracts.GetLinksCommand{
		Type:        kafkacontracts.SubscriptionCommandGetLinks,
		CommandID:   uuid.NewString(),
		TelegramID:  accountID,
		ClientGroup: client,
	}
	if err := a.publishSubscriptionCommand(ctx, accountID, cmd); err != nil {
		log.Printf("[tg-bot] publish get_links error: %v", err)
		a.sendText(chatID, "Сейчас не получается сформировать ссылку доступа 😔", mainMenuWithBackKeyboard())
		return false
	}
	return true
}

func (a *App) sendScreen(chatID int64, s screen) {
	msg := tgbotapi.NewMessage(chatID, s.text)
	msg.ParseMode = s.parseMode()
	msg.DisableWebPagePreview = true
	msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(s.rows...)
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] send screen failed: %v", err)
	}
}

// editScreen заменяет содержимое сообщения, под которым нажата кнопка. Если
// его уже нельзя изменить (старое, удалено), экран приходит новым.
func (a *App) editScreen(chatID int64, messageID int, s screen) {
	edit := tgbotapi.NewEditMessageTextAndMarkup(chatID, messageID, s.text, tgbotapi.NewInlineKeyboardMarkup(s.rows...))
	edit.ParseMode = s.parseMode()
	edit.DisableWebPagePreview = true
	_, err := a.bot.Send(edit)
	if err == nil || strings.Contains(err.Error(), "message is not modified") {
		return
	}
	log.Printf("[tg-bot] edit screen failed, sending a new message: %v", err)
	a.sendScreen(chatID, s)
}

// staleCallbackText — ответ на кнопку, которой бот не знает (сообщение
// прежней версии). Без ответа Telegram показывает на кнопке «загрузку».
const staleCallbackText = "Эта кнопка устарела — воспользуйтесь меню внизу экрана."

// handleCallbackQuery выполняет действие inline-кнопки. Нажавшего определяет
// Telegram (cq.From), а не содержимое кнопки.
func (a *App) handleCallbackQuery(ctx context.Context, cq *tgbotapi.CallbackQuery) {
	if cq == nil || cq.ID == "" {
		return
	}
	private := cq.From != nil && cq.Message != nil && cq.Message.Chat != nil &&
		cq.Message.Chat.Type == "private" && cq.Message.Chat.ID == cq.From.ID
	forDevices := cq.Data == cbDevices || strings.HasPrefix(cq.Data, cbDevices+":")
	known := forDevices || cq.Data == cbConnect || strings.HasPrefix(cq.Data, cbConnect+":") || strings.HasPrefix(cq.Data, cbAction)
	if !private || !known {
		a.answerCallback(cq.ID, staleCallbackText)
		return
	}
	chatID := cq.From.ID
	leave, verdict := a.gates.enter(chatID)
	if verdict != gatePass {
		if verdict == gateWarn {
			a.answerCallback(cq.ID, tooFastText)
		}
		return
	}
	defer leave()

	state, err := a.stateStore.Get(ctx, chatID)
	if err != nil || state == nil {
		log.Printf("[tg-bot] failed to get state chat=%d err=%v", chatID, err)
		state = &ChatState{Step: StepMainMenu}
	}
	a.rememberUserProfile(ctx, cq.From)
	log.Printf("[tg-bot] callback chat=%d data=%q", chatID, cq.Data)

	if action, ok := strings.CutPrefix(cq.Data, cbAction); ok {
		a.handleAction(ctx, cq.ID, chatID, state, kafkacontracts.TgAction(action))
		return
	}
	if forDevices {
		a.handleDevicesCallback(ctx, cq, chatID, state)
		return
	}
	if client, ok := strings.CutPrefix(cq.Data, "c:l:"); ok {
		if _, known := clients.Lookup(client); !known {
			a.answerCallback(cq.ID, staleCallbackText)
			return
		}
		a.answerCallback(cq.ID, "Готовлю ссылку — пришлю отдельным сообщением")
		a.requestLink(ctx, chatID, client)
		return
	}
	accountID, ok := a.account(ctx, chatID)
	if !ok {
		a.answerCallback(cq.ID, "")
		return
	}
	s, ok := a.connectScreen(ctx, accountID, cq.Data)
	if !ok {
		a.answerCallback(cq.ID, staleCallbackText)
		return
	}
	a.answerCallback(cq.ID, "")
	a.editScreen(chatID, cq.Message.MessageID, s)
}

func (a *App) answerCallback(id, text string) {
	if _, err := a.bot.Request(tgbotapi.NewCallback(id, text)); err != nil {
		log.Printf("[tg-bot] answer callback query failed: %v", err)
	}
}

func (a *App) handleAction(ctx context.Context, callbackID string, chatID int64, state *ChatState, action kafkacontracts.TgAction) {
	switch action {
	case kafkacontracts.TgActionConnect:
		a.answerCallback(callbackID, "")
		a.handleConnect(ctx, chatID, state)
	case kafkacontracts.TgActionSupport:
		a.answerCallback(callbackID, "")
		s := screen{text: supportText()}
		if url := supportTelegramURL(); url != "" {
			s.row(urlButton("💬 Написать в Telegram", url))
		}
		s.row(actionButton("📲 Инструкция по подключению", kafkacontracts.TgActionConnect))
		a.sendPlainScreen(chatID, s)
	case kafkacontracts.TgActionBuy:
		a.answerCallback(callbackID, "")
		a.handleMainMenuChoice(ctx, chatID, state, btnBuySubscription)
	case kafkacontracts.TgActionFriends:
		a.answerCallback(callbackID, "")
		a.handleReferralMenu(ctx, chatID, state)
	case kafkacontracts.TgActionDevices:
		a.answerCallback(callbackID, "")
		a.handleDevices(ctx, chatID, state)
	case actionTrial:
		a.answerCallback(callbackID, "")
		a.handleStartTrial(ctx, chatID, state)
	case kafkacontracts.TgActionTipsOff:
		a.setTips(ctx, callbackID, chatID, false)
	case actionTipsOn:
		a.setTips(ctx, callbackID, chatID, true)
	default:
		a.answerCallback(callbackID, staleCallbackText)
	}
}

// sendPlainScreen — экран без разметки: контакты поддержки берутся из
// настроек, и подчёркивание в них сломало бы Markdown.
func (a *App) sendPlainScreen(chatID int64, s screen) {
	msg := tgbotapi.NewMessage(chatID, s.text)
	msg.DisableWebPagePreview = true
	msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(s.rows...)
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] send screen failed: %v", err)
	}
}

// setTips включает и выключает подсказки (помощь с подключением и советы
// пробного периода). Сообщения об оплате и сроке подписки приходят всегда.
func (a *App) setTips(ctx context.Context, callbackID string, chatID int64, enabled bool) {
	if a.accounts == nil {
		a.answerCallback(callbackID, staleCallbackText)
		return
	}
	a.answerCallback(callbackID, "")
	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	if err := a.accounts.SetTips(ctx, accountID, enabled); err != nil {
		log.Printf("[tg-bot] set tips failed account=%d: %v", accountID, err)
		a.sendText(chatID, serviceBusyText, mainMenuKeyboard())
		return
	}
	s := screen{text: "🔕 Подсказки отключены. Сообщения об оплате и сроке подписки приходить будут."}
	s.row(actionButton("🔔 Включить снова", actionTipsOn))
	if enabled {
		s = screen{text: "🔔 Подсказки снова включены."}
		s.row(actionButton("🔕 Отключить", kafkacontracts.TgActionTipsOff))
	}
	a.sendPlainScreen(chatID, s)
}

// supportTelegramURL — ссылка на чат поддержки из SUPPORT_TELEGRAM (@имя).
func supportTelegramURL() string {
	name := strings.TrimPrefix(strings.TrimSpace(os.Getenv("SUPPORT_TELEGRAM")), "@")
	if name == "" || strings.ContainsFunc(name, func(r rune) bool {
		return r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
	}) {
		return ""
	}
	return "https://t.me/" + name
}
