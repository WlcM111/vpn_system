package tg_bot_gateway

import (
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/plans"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

const (
	btnBuySubscription = "💳 Купить подписку"
	btnMySubscription  = "📦 Моя подписка"
	btnTrial           = "✨ Пробный период"
	// btnCancelSub убрана из меню: автосписаний нет, отменять нечего. Текст
	// оставлен, чтобы нажатие на кнопку из старой клавиатуры получило
	// пояснение, а не случайное действие (см. handleRemovedButton).
	btnCancelSub = "⛔ Отменить подписку"
	// btnConnect — подключение по шагам: устройство → приложение → импорт.
	btnConnect = "📲 Подключиться"
	// btnDownloadVPN — прежняя кнопка на этом месте; остаётся на старых
	// клавиатурах и открывает то же самое.
	btnDownloadVPN = "⬇️ Скачать приложение"
	// btnDevices — список устройств, места сверх тарифа, отключение.
	btnDevices  = "📱 Управление устройствами"
	btnSupport  = "🆘 Поддержка"
	btnMainMenu = "🏠 Главное меню"

	// Новый раздел «Описание услуг» и кнопки документов.
	btnServicesInfo = "📄 Описание услуг"
	btnDocUser      = "📘 Пользовательское соглашение"
	btnDocOffer     = "📗 Публичная оферта"
	btnDocPrivacy   = "📕 Политика конфиденциальности"
	btnDocRefund    = "📙 Политика возврата"

	// Крипто-кнопки временно скрыты из меню. Константы оставлены — обработчики
	// в handlers.go продолжают существовать, чтобы при возврате крипты вернуть
	// кнопки в buyMenuKeyboard без восстановления логики.
	btnPlanMonthlyCrypto   = "🪙 Крипта 30 дней"
	btnPlanQuarterlyCrypto = "🪙 Крипта 90 дней"

	// Привязка/отвязка карты не используются: оплата разовая, карта не
	// сохраняется. Тексты нужны только для пояснения при нажатии на кнопку из
	// старой клавиатуры (см. handleRemovedButton).
	btnBindCard   = "🔗 Привязать карту"
	btnUnbindCard = "🔓 Отвязать карту"

	// Способы оплаты после выбора тарифа — ровно два, в этом порядке.
	// Подписи заданы требованием дословно.
	btnPayMethodPlatega  = "Способ 1 - рекомендуемый"
	btnPayMethodYooKassa = "Способ 2"

	btnBack = "⬅️ Назад"

	btnGetConfig = "🔗 Получить ссылку доступа"

	btnRotateToken = "🔑 Перевыпустить ссылку"

	// Выбор приложения при выдаче ссылки — только на старых клавиатурах;
	// теперь приложение выбирается в «Подключиться».
	btnClientHapp = "⭐ Happ / Incy — рекомендуем"
	btnClientXray = "v2RayTun / Streisand"

	// Реферальная программа.
	btnReferral       = "🎁 Реферальная программа"
	btnReferralCopy   = "🔗 Скопировать мою ссылку"
	btnReferralRedeem = "🎁 Получить бесплатные месяцы"
)

// planButtonLabel формирует подпись кнопки тарифа с ценой:
//
//	«💳 Подписка 30 дней — 89 ₽»
func planButtonLabel(base, priceRUB string) string {
	return base + " — " + priceRUB + " ₽"
}

// Готовые подписи кнопок тарифов с ценой (используются в меню и для роутинга).
// Цена читается при каждом построении клавиатуры — это дёшево.
func labelMonthly() string    { return planLabel(kafkacontracts.PlanCodeMonthly) }
func labelQuarterly() string  { return planLabel(kafkacontracts.PlanCodeQuarterly) }
func labelSemiannual() string { return planLabel(kafkacontracts.PlanCodeSemiannual) }
func labelAnnual() string     { return planLabel(kafkacontracts.PlanCodeAnnual) }

func planLabel(code kafkacontracts.PlanCode) string {
	p, _ := plans.Find(string(code))
	return planButtonLabel("💳 "+p.Title, p.PriceRUB)
}

// ---------------------------------------------------------------------------
// Клавиатуры.
// ---------------------------------------------------------------------------

func mainMenuKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnBuySubscription),
			tgbotapi.NewKeyboardButton(btnMySubscription),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnTrial),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnConnect),
			tgbotapi.NewKeyboardButton(btnSupport),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnDevices),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnServicesInfo),
			tgbotapi.NewKeyboardButton(btnReferral),
		),
	)
}

// referralMenuKeyboard — меню реферальной программы.
func referralMenuKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnReferralCopy),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnReferralRedeem),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnBack),
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

// buyMenuKeyboard — меню тарифов. Крипта и привязка карты скрыты; четыре тарифа
// картой с ценами, по две кнопки в ряд.
func buyMenuKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(labelMonthly()),
			tgbotapi.NewKeyboardButton(labelQuarterly()),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(labelSemiannual()),
			tgbotapi.NewKeyboardButton(labelAnnual()),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnBack),
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

// paymentMethodKeyboard — выбор способа оплаты выбранного тарифа: ровно два
// способа, первый — рекомендуемый (Platega), второй — YooKassa.
func paymentMethodKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnPayMethodPlatega),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnPayMethodYooKassa),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnBack),
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

// servicesMenuKeyboard — подменю «Описание услуг» с тремя документами.
func servicesMenuKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnDocUser),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnDocOffer),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnDocPrivacy),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnDocRefund),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnBack),
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

func trialOrBuyKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnTrial),
			tgbotapi.NewKeyboardButton(btnBuySubscription),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

func mySubKeyboardWithConfig() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnConnect),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnGetConfig),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnRotateToken),
		),
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

func mainMenuWithBackKeyboard() tgbotapi.ReplyKeyboardMarkup {
	return tgbotapi.NewReplyKeyboard(
		tgbotapi.NewKeyboardButtonRow(
			tgbotapi.NewKeyboardButton(btnMainMenu),
		),
	)
}

// allKeyboards — все reply-клавиатуры бота.
func allKeyboards() []tgbotapi.ReplyKeyboardMarkup {
	return []tgbotapi.ReplyKeyboardMarkup{
		mainMenuKeyboard(), referralMenuKeyboard(), buyMenuKeyboard(), paymentMethodKeyboard(),
		servicesMenuKeyboard(), trialOrBuyKeyboard(), mySubKeyboardWithConfig(),
	}
}
