package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"math"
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

	if err := a.sendSiteCode(chatID, op); err != nil {
		log.Printf("[tg-bot] send site code failed chat=%d: %v", chatID, err)
		// Код не дошёл: ссылку можно открыть ещё раз, не дожидаясь паузы.
		if err := a.site.auth.ForgetSend(opCtx, op.ID); err != nil {
			log.Printf("[tg-bot] forget site code failed: %v", err)
		}
		return
	}
	log.Printf("[tg-bot] site code sent chat=%d purpose=%s", chatID, op.Purpose)
}

func (a *App) sendSiteCode(chatID int64, op *webauth.Opened) error {
	msg := tgbotapi.NewMessage(chatID, siteCodeText(op))
	msg.ParseMode = "HTML"
	_, err := a.bot.Send(msg)
	return err
}

// deliverSiteCode отвечает на просьбу сайта прислать код: человек ввёл своё имя
// в Telegram и ждёт сообщение, ссылку на бота он не открывал.
//
// Имя из базы сначала сверяется с Telegram (getChat): оно могло смениться и
// перейти другому. Код получает только нынешний владелец имени. Если такого
// пользователя у бота нет, бот молчит, а сайт предлагает открыть ссылку:
// писать первым незнакомому человеку Telegram ботам не разрешает. Имена тех,
// кто давно не писал, обновляет checkNamesLoop.
//
// Ошибка возвращается, только если код не выпущен или Telegram точно его не
// принял: сообщение Kafka придёт ещё раз.
func (a *App) deliverSiteCode(ctx context.Context, requestID string) error {
	if a.site == nil || a.accounts == nil {
		return nil
	}
	opCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	to, err := a.site.auth.FindRecipients(opCtx, requestID)
	if errors.Is(err, webauth.ErrGone) {
		return nil // запрос завершён, просрочен или ответ уже отправлен
	}
	if err != nil {
		return err
	}
	for _, chatID := range to.Telegram {
		chat, err := a.bot.GetChat(tgbotapi.ChatInfoConfig{ChatConfig: tgbotapi.ChatConfig{ChatID: chatID}})
		if err != nil {
			if outcome, _, _ := classifySend(err); outcome == sendRejected {
				log.Printf("[tg-bot] site code: chat=%d is not available: %v", chatID, err)
				continue
			}
			return fmt.Errorf("check telegram name: %w", err)
		}
		if to.ByName && !accounts.SameUsername(chat.UserName, to.Challenge.UsernameHint) {
			// Имя в базе устарело. Запоминаем нынешнее, код не отправляем.
			if err := a.accounts.SaveTelegramName(opCtx, chatID, chat.UserName); err != nil {
				return err
			}
			continue
		}
		return a.answerSiteRequest(opCtx, requestID, profileOf(chatID, chat.UserName, chat.FirstName, chat.LastName))
	}
	log.Printf("[tg-bot] site code: nobody to write to, the site offers the link")
	return nil
}

func (a *App) answerSiteRequest(ctx context.Context, requestID string, p accounts.Profile) error {
	op, err := a.site.auth.IssueDirect(ctx, requestID, p)
	switch {
	case errors.Is(err, webauth.ErrGone), errors.Is(err, webauth.ErrTooMany), errors.Is(err, webauth.ErrOtherUser):
		return nil // за это время запрос завершён или передан другому Telegram
	case err != nil:
		return err
	}
	sendErr := a.sendSiteCode(p.TelegramID, op)
	outcome, reason, _ := classifySend(sendErr)
	if outcome == sendOK || outcome == sendUncertain {
		// Ответ потерян — сообщение могло и дойти. Второй код отменил бы первый,
		// поэтому сам бот не повторяет: на сайте есть кнопка «Отправить ещё раз».
		log.Printf("[tg-bot] site code sent chat=%d purpose=%s confirmed=%t", p.TelegramID, op.Purpose, sendErr == nil)
		return nil
	}
	log.Printf("[tg-bot] send site code failed chat=%d reason=%s: %v", p.TelegramID, reason, sendErr)
	retry := outcome == sendNotAccepted
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := a.site.auth.Undelivered(saveCtx, requestID, retry); err != nil {
		return err
	}
	if retry {
		return fmt.Errorf("telegram did not accept the code message: %w", sendErr)
	}
	a.noteUndeliverable(saveCtx, p.TelegramID, sendErr)
	return nil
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
		sb.WriteString("🔐 <b>Вход на сайт House VPN</b>\n")
	}
	fmt.Fprintf(&sb, "\nКод: <code>%s</code>\n\n", op.Code)
	if op.ClientLabel != "" {
		fmt.Fprintf(&sb, "Запрос из браузера: %s.\n", html.EscapeString(op.ClientLabel))
	}
	if note := usernameNote(op.UsernameHint, op.Telegram.Username); note != "" {
		sb.WriteString(html.EscapeString(note) + "\n")
	}
	fmt.Fprintf(&sb, "Код действует %s, вводить его нужно в том же браузере.\n\n", minutesLeft(op.ExpiresAt))
	sb.WriteString(
		"⚠️ Никому его не сообщайте, даже поддержке. Если вы ничего не запрашивали на сайте, просто не вводите код: без него ничего не произойдёт.")
	return sb.String()
}

// minutesLeft — срок кода словами. Обычно это 10 минут; меньше — если просьба
// сайта дошла до бота с задержкой: срок отсчитывается от неё.
func minutesLeft(until time.Time) string {
	n := max(1, int(math.Ceil(time.Until(until).Minutes())))
	switch {
	case n%10 == 1 && n%100 != 11:
		return fmt.Sprintf("%d минуту", n)
	case n%10 >= 2 && n%10 <= 4 && (n%100 < 12 || n%100 > 14):
		return fmt.Sprintf("%d минуты", n)
	default:
		return fmt.Sprintf("%d минут", n)
	}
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
