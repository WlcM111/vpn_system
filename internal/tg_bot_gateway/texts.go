package tg_bot_gateway

import (
	"os"
	"strings"
	"time"
)

// welcomeText — приветственное сообщение бота (точный текст по требованию).
func welcomeText() string {
	return "👋 *Добро пожаловать в House VPN!*\n" +
		"\n" +
		"🔐 Мы помогаем настроить защищённое сетевое соединение для безопасной передачи данных через приложения *v2RAGE*, *INCY*, *v2RayTun* или *Happ*.\n" +
		"\n" +
		"💎 *Почему выбирают нас:*\n" +
		"• очень низкие цены;\n" +
		"• стабильное подключение;\n" +
		"• высокая скорость;\n" +
		"• все необходимые и лучшие локации.\n" +
		"\n" +
		"✨ *Что можно сделать в боте:*\n" +
		"💳 Выбрать подходящий тариф\n" +
		"🎁 Активировать бесплатный пробный период\n" +
		"📲 Получить инструкцию по подключению\n" +
		"💬 Обратиться в поддержку\n" +
		"\n" +
		"👇 Выберите действие в меню ниже."
}

// tooFastText — нажатия идут чаще, чем бот их выполняет (chatGates).
const tooFastText = "Слишком много нажатий подряд. Подождите несколько секунд и попробуйте снова."

// supportText — контакты поддержки.
func supportText() string {
	email := strings.TrimSpace(os.Getenv("SUPPORT_EMAIL"))
	if email == "" {
		email = "support@example.com"
	}
	tg := strings.TrimSpace(os.Getenv("SUPPORT_TELEGRAM"))
	if tg == "" {
		tg = "@support"
	}
	return "Если что-то не работает или есть вопросы — напиши нам:\n\n" +
		"✉️ Email: " + email + "\n" +
		"💬 Telegram: " + tg
}

// ----------------------------------------------------------------------------
// Тексты, связанные с оплатой и описанием услуг.
// ----------------------------------------------------------------------------

// servicesDescriptionText — текст над кнопками раздела «Описание услуг».
func servicesDescriptionText() string {
	return "📄 Описание услуг и документы.\n\nВыбери документ, чтобы открыть его 👇"
}

// documentsUnavailableText — если Telegraph-страницы ещё не опубликованы.
func documentsUnavailableText() string {
	return "Документы сейчас готовятся, попробуй открыть их чуть позже 🙏"
}

func formatDate(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.Format("02.01.2006")
}
