package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Рассылка всем пользователям с журналом (bot_broadcasts). Её создаёт
// scripts/broadcast.sh, а бот отправляет: по одному сообщению, не чаще, чем
// разрешает Telegram, с продолжением после перезапуска.
//
// Одному человеку — не больше одного сообщения. Поэтому перед отправкой строка
// переводится в sending, а потерянный ответ (uncertain) не повторяется.
// ============================================================================

const (
	// Telegram разрешает ботам около 30 сообщений в секунду всем вместе. Часть
	// остаётся ответам тем, кто пользуется ботом во время рассылки.
	broadcastPause = 50 * time.Millisecond
	broadcastIdle  = 3 * time.Second
	broadcastRetry = 30 * time.Second
)

// errNoSite — кнопка ведёт на сайт, а бот не знает его адреса.
var errNoSite = errors.New("the site button needs WEB_PUBLIC_URL and HOUSE_WEB_SECRET")

func (a *App) broadcastLoop(ctx context.Context) {
	if a.pgPool == nil {
		return
	}
	for {
		err := a.closeInterruptedBroadcasts(ctx)
		if err == nil {
			break
		}
		log.Printf("[tg-bot] broadcast: %v", err)
		if !sleepCtx(ctx, broadcastRetry) {
			return
		}
	}
	for {
		wait, err := a.broadcastNext(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("[tg-bot] broadcast: %v", err)
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// closeInterruptedBroadcasts вызывается при запуске: отправку, которую оборвал
// перезапуск, повторять нельзя — неизвестно, дошло ли сообщение.
func (a *App) closeInterruptedBroadcasts(ctx context.Context) error {
	if _, err := a.pgPool.Exec(ctx, `
		UPDATE bot_broadcast_recipients SET status = 'uncertain', reason = 'restart', updated_at = now()
		WHERE status = 'sending'`); err != nil {
		return fmt.Errorf("close interrupted: %w", err)
	}
	return nil
}

// broadcastNext отправляет одно сообщение и сообщает, сколько ждать до
// следующего.
func (a *App) broadcastNext(ctx context.Context) (time.Duration, error) {
	var name, message, buyButton, siteButton string
	var chatID int64
	err := a.pgPool.QueryRow(ctx, `
		WITH next AS (
			SELECT r.broadcast, r.telegram_id
			FROM bot_broadcast_recipients r JOIN bot_broadcasts b ON b.name = r.broadcast
			WHERE r.status = 'pending' AND b.status = 'active' AND b.expires_at > now()
			ORDER BY b.created_at, r.telegram_id
			LIMIT 1
			FOR UPDATE OF r SKIP LOCKED
		)
		UPDATE bot_broadcast_recipients r SET status = 'sending', updated_at = now()
		FROM next, bot_broadcasts b
		WHERE r.broadcast = next.broadcast AND r.telegram_id = next.telegram_id AND b.name = r.broadcast
		RETURNING b.name, b.message, b.buy_button, b.site_button, r.telegram_id
	`).Scan(&name, &message, &buyButton, &siteButton, &chatID)
	if errors.Is(err, pgx.ErrNoRows) {
		return broadcastIdle, a.finishBroadcasts(ctx)
	}
	if err != nil {
		return broadcastRetry, fmt.Errorf("take the next recipient: %w", err)
	}

	msg := tgbotapi.NewMessage(chatID, message)
	msg.ParseMode = "HTML"
	msg.DisableWebPagePreview = true
	var sent tgbotapi.Message
	rows, sendErr := a.broadcastButtons(buyButton, siteButton)
	if sendErr == nil {
		if len(rows) > 0 {
			msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(rows...)
		}
		sent, sendErr = a.bot.Send(msg)
	}

	// Результат записывается даже при остановке сервиса: иначе он потерян.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	status, reason, wait := "sent", "", broadcastPause
	switch outcome, why, retry := classifySend(sendErr); {
	case outcome == sendOK:
	case outcome == sendNotAccepted:
		status, reason, wait = "pending", why, max(retry, broadcastPause)
	case errors.Is(sendErr, errNoSite), outcome == sendRejected && rejectsEveryone(sendErr):
		status = "pending"
		if _, err := a.pgPool.Exec(saveCtx, `
			UPDATE bot_broadcasts SET status = 'stopped', error = $2, updated_at = now() WHERE name = $1
		`, name, sendErr.Error()); err != nil {
			return broadcastRetry, fmt.Errorf("stop %s: %w", name, err)
		}
		log.Printf("[tg-bot] broadcast %s is stopped, the message itself cannot be sent: %v", name, sendErr)
	case outcome == sendRejected:
		status, reason = "rejected", why
		a.noteUndeliverable(saveCtx, chatID, sendErr)
	default:
		// Похоже на сбой Telegram: не торопимся, чтобы не потерять остальных.
		status, reason, wait = "uncertain", why, broadcastRetry
	}
	if _, err := a.pgPool.Exec(saveCtx, `
		UPDATE bot_broadcast_recipients
		SET status = $3, reason = $4, message_id = NULLIF($5::bigint, 0), updated_at = now()
		WHERE broadcast = $1 AND telegram_id = $2
	`, name, chatID, status, reason, int64(sent.MessageID)); err != nil {
		// Строка осталась в sending и закроется как uncertain после перезапуска:
		// второй раз тому же человеку сообщение не уйдёт.
		return broadcastRetry, fmt.Errorf("save the result for chat %d: %w", chatID, err)
	}
	return wait, nil
}

// broadcastButtons — кнопки под сообщением, по одной в ряд: выбор тарифа и сайт.
func (a *App) broadcastButtons(buy, site string) ([][]tgbotapi.InlineKeyboardButton, error) {
	var rows [][]tgbotapi.InlineKeyboardButton
	if buy != "" {
		rows = append(rows, tgbotapi.NewInlineKeyboardRow(actionButton(buy, kafkacontracts.TgActionBuy)))
	}
	if site != "" {
		if a.site == nil {
			return nil, errNoSite
		}
		rows = append(rows, tgbotapi.NewInlineKeyboardRow(urlButton(site, a.site.publicURL+"/")))
	}
	return rows, nil
}

// finishBroadcasts закрывает рассылки, которым больше некому писать.
func (a *App) finishBroadcasts(ctx context.Context) error {
	if _, err := a.pgPool.Exec(ctx, `
		UPDATE bot_broadcast_recipients r SET status = 'expired', updated_at = now()
		FROM bot_broadcasts b
		WHERE b.name = r.broadcast AND b.status = 'active' AND b.expires_at <= now() AND r.status = 'pending'
	`); err != nil {
		return fmt.Errorf("expire: %w", err)
	}
	rows, err := a.pgPool.Query(ctx, `
		UPDATE bot_broadcasts b SET status = 'done', updated_at = now()
		WHERE b.status = 'active' AND NOT EXISTS (
			SELECT 1 FROM bot_broadcast_recipients r
			WHERE r.broadcast = b.name AND r.status IN ('pending', 'sending'))
		RETURNING b.name`)
	if err != nil {
		return fmt.Errorf("finish: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("finish: %w", err)
	}
	for _, name := range names {
		log.Printf("[tg-bot] broadcast %s is finished", name)
	}
	return nil
}

// rejectsEveryone — отказ относится не к получателю, а к сообщению (разметка,
// длина, кнопка) или к самому боту: остальным отправлять бессмысленно.
func rejectsEveryone(err error) bool {
	var api *tgbotapi.Error
	if !errors.As(err, &api) {
		return false
	}
	if botRefused(err) {
		return true
	}
	text := strings.ToLower(api.Message)
	for _, s := range []string{"can't parse", "message is too long", "text is empty", "button"} {
		if strings.Contains(text, s) {
			return true
		}
	}
	return false
}
