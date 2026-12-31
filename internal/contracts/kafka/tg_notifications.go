package kafka

type TgKeyboard string

const (
	TgKeyboardMainMenu             TgKeyboard = "main_menu"
	TgKeyboardBuyMenu              TgKeyboard = "buy_menu"
	TgKeyboardTrialOrBuy           TgKeyboard = "trial_or_buy"
	TgKeyboardMySubscriptionConfig TgKeyboard = "my_subscription_with_config"
	TgKeyboardMainMenuWithBack     TgKeyboard = "main_menu_with_back"
	// TgKeyboardPaymentMethod — выбор способа оплаты для уже выбранного
	// тарифа («Способ 1 - рекомендуемый» / «Способ 2»). Billing просит
	// показать его, когда счёт выбранным способом создать не удалось.
	TgKeyboardPaymentMethod TgKeyboard = "payment_method"
)

// TgAction — действие inline-кнопки. Бот выполняет только известные действия.
type TgAction string

const (
	// TgActionConnect — выбор устройства и подключение.
	TgActionConnect TgAction = "connect"
	// TgActionSupport — контакты поддержки.
	TgActionSupport TgAction = "support"
	// TgActionBuy — выбор тарифа.
	TgActionBuy TgAction = "buy"
	// TgActionFriends — реферальная программа.
	TgActionFriends TgAction = "friends"
	// TgActionDevices — управление устройствами.
	TgActionDevices TgAction = "devices"
	// TgActionTipsOff — больше не присылать подсказки.
	TgActionTipsOff TgAction = "tips_off"
)

// TgInlineButton — кнопка под сообщением.
type TgInlineButton struct {
	Text   string   `json:"text"`
	Action TgAction `json:"action"`
}

// DevicesButton открывает раздел «Управление устройствами».
var DevicesButton = TgInlineButton{Text: "📱 Управление устройствами", Action: TgActionDevices}

type TgNotification struct {
	// TelegramID — номер аккаунта (accounts.account_id). Адрес чата бот
	// определяет сам; если Telegram не привязан, сообщение не отправляется.
	TelegramID int64      `json:"telegram_id"`
	Message    string     `json:"message"`
	ParseMode  string     `json:"parse_mode,omitempty"`
	Keyboard   TgKeyboard `json:"keyboard,omitempty"`
	// PayURL — если задан, под сообщением показывается inline-кнопка «Оплатить»
	// с этой ссылкой (ссылка на оплату Platega или YooKassa). Не сочетается
	// с Keyboard в одном сообщении (Telegram-ограничение), поэтому при PayURL
	// reply-клавиатура игнорируется.
	PayURL string `json:"pay_url,omitempty"`
	// Buttons — inline-кнопки, по одной в строке. С Keyboard не сочетаются по
	// той же причине.
	Buttons []TgInlineButton `json:"buttons,omitempty"`
	// NudgeID — запись user_nudges. Такое сообщение бот перед отправкой
	// перепроверяет и отправляет не больше одного раза (internal/nudges).
	NudgeID int64 `json:"nudge_id,omitempty"`
	// SiteRequest — запрос подтверждения с сайта (web_auth_challenges.id).
	// Получателя находит бот, он же выпускает и отправляет код (internal/webauth):
	// в самом сообщении ни кода, ни адресата нет, остальные поля не заполняются.
	SiteRequest string `json:"site_request,omitempty"`
}
