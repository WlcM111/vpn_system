package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/webauth"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// handleSiteRequest отвечает на /start w<запрос>: человек перешёл с сайта,
// чтобы войти, привязать Telegram или подтвердить действие.
//
// Переход ничего не подтверждает сам: бот присылает код, а решает ввод кода на
// сайте. Поэтому здесь не создаётся ни аккаунт, ни профиль, ни пробный период —
// обработчик вызывается раньше rememberUserProfile.
func (a *App) handleSiteRequest(ctx context.Context, chatID int64, from *tgbotapi.User, arg string) {
	if a.site == nil {
		a.sendHTML(chatID, "Вход на сайт через бота сейчас недоступен. Попробуйте позже или войдите по почте.")
		return
	}
	opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	op, err := a.site.auth.OpenTelegram(opCtx, arg, profileOf(from.ID, from.UserName, from.FirstName, from.LastName))
	switch {
	case errors.Is(err, webauth.ErrTooSoon):
		a.sendHTML(chatID, "Код уже отправлен — он в сообщении выше. Новый можно запросить через минуту, открыв ссылку с сайта ещё раз.")
		return
	case errors.Is(err, webauth.ErrTooMany):
		a.sendHTML(chatID, "Для этого запроса кодов больше не будет. Вернитесь на сайт и начните заново.")
		return
	case errors.Is(err, webauth.ErrOtherUser):
		a.sendHTML(chatID, "Этот запрос открыт из другого аккаунта Telegram. Вернитесь на сайт и начните заново — или откройте ссылку из нужного аккаунта.")
		return
	case errors.Is(err, webauth.ErrGone):
		a.sendHTML(chatID, "Ссылка устарела: она действует 10 минут и только один раз. Вернитесь на сайт и начните заново.")
		return
	case err != nil:
		log.Printf("[tg-bot] open site request failed chat=%d: %v", chatID, err)
		a.sendHTML(chatID, serviceBusyText)
		return
	}

	msg := tgbotapi.NewMessage(chatID, siteCodeText(op))
	msg.ParseMode = "HTML"
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] send site code failed chat=%d: %v", chatID, err)
		// Код не дошёл: ссылку можно открыть ещё раз, не дожидаясь паузы.
		if err := a.site.auth.ForgetSend(opCtx, op.ID); err != nil {
			log.Printf("[tg-bot] forget site code failed: %v", err)
		}
		return
	}
	log.Printf("[tg-bot] site code sent chat=%d purpose=%s", chatID, op.Purpose)
}

func (a *App) sendHTML(chatID int64, text string) {
	msg := tgbotapi.NewMessage(chatID, text)
	msg.ParseMode = "HTML"
	if _, err := a.bot.Send(msg); err != nil {
		log.Printf("[tg-bot] failed to send message: %v", err)
	}
}

// siteCodeText — сообщение с кодом. Из него должно быть ясно, что именно
// подтверждается: код для входа и код для привязки ведут к разным последствиям.
func siteCodeText(op *webauth.Opened) string {
	var sb strings.Builder
	switch op.Purpose {
	case webauth.PurposeLink:
		sb.WriteString("🔗 <b>Привязка Telegram к аккаунту House VPN</b>\n\n")
		if op.AccountEmail != "" {
			fmt.Fprintf(&sb, "Аккаунт: %s\n", html.EscapeString(accounts.MaskEmail(op.AccountEmail)))
		}
		sb.WriteString("После ввода кода этот Telegram и почта будут открывать один аккаунт.\n")
	case webauth.PurposeReauth:
		sb.WriteString("🔐 <b>Подтверждение на сайте House VPN</b>\n\nСайт просит подтвердить, что это вы.\n")
	default:
		sb.WriteString("🔐 <b>Вход на сайт House VPN</b>\n\n")
	}
	fmt.Fprintf(&sb, "\nКод: <code>%s</code>\n\n", op.Code)
	if op.ClientLabel != "" {
		fmt.Fprintf(&sb, "Запрос из браузера: %s.\n", html.EscapeString(op.ClientLabel))
	}
	if note := usernameNote(op.UsernameHint, op.Telegram.Username); note != "" {
		sb.WriteString(html.EscapeString(note) + "\n")
	}
	sb.WriteString("Код действует 10 минут, вводить его нужно в том же браузере.\n\n" +
		"⚠️ Никому его не сообщайте, даже поддержке. Если вы ничего не запрашивали на сайте, просто не вводите код: без него ничего не произойдёт.")
	return sb.String()
}

// usernameNote объясняет расхождение введённого на сайте имени с настоящим.
func usernameNote(hint, actual string) string {
	switch {
	case hint == "" || strings.EqualFold(hint, actual):
		return ""
	case actual == "":
		return "На сайте указано имя @" + hint + ", а у этого Telegram имени нет. Код — для аккаунта, из которого вы сейчас пишете."
	default:
		return "На сайте указано имя @" + hint + ", а вы пишете как @" + actual + ". Код — для аккаунта @" + actual + "."
	}
}
