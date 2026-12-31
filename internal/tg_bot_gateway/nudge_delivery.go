package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/nudges"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// ============================================================================
// Доставка подсказок (internal/nudges).
//
// Обычное уведомление при сбое повторяется: лишнее «оплата прошла» лучше
// потерянного. Подсказка — наоборот: она одна, и повторять её нельзя, если
// неизвестно, дошла ли первая. Поэтому перед отправкой строка переводится в
// sending, и дальше возможны только: sent, skipped (Telegram точно отказал),
// uncertain (ответ потерян) или возврат в расписание (Telegram точно не принял:
// ограничение частоты или соединение не установлено).
// ============================================================================

// deliverNudge перепроверяет условия и отправляет подсказку. Ошибка означает
// «до отправки не дошло» — сообщение Kafka будет обработано ещё раз.
func (a *App) deliverNudge(ctx context.Context, n *kafkacontracts.TgNotification) error {
	if a.pgPool == nil {
		return nil
	}
	chatID, msg, err := a.claimNudge(ctx, n.NudgeID, time.Now().UTC())
	if err != nil || msg == nil {
		return err
	}
	sent, sendErr := a.bot.Send(msg)
	// Результат записывается даже при остановке сервиса: иначе он потерян.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	switch outcome, reason, retry := classifySend(sendErr); outcome {
	case sendOK:
		err = nudges.MarkSent(saveCtx, a.pgPool, n.NudgeID, int64(sent.MessageID))
	case sendRejected:
		a.noteUndeliverable(saveCtx, chatID, sendErr)
		err = nudges.MarkRejected(saveCtx, a.pgPool, n.NudgeID, reason)
	case sendNotAccepted:
		err = nudges.RetryLater(saveCtx, a.pgPool, n.NudgeID, reason, time.Now().UTC().Add(retry))
	default:
		err = nudges.MarkUncertain(saveCtx, a.pgPool, n.NudgeID, reason)
	}
	if sendErr != nil {
		log.Printf("[tg-bot] nudge %d not confirmed: %v", n.NudgeID, sendErr)
	}
	if err != nil {
		// Строка осталась в sending: nudges.CloseAbandoned закроет её как
		// uncertain. Повторять отправку из-за этого нельзя.
		log.Printf("[tg-bot] save nudge %d result failed: %v", n.NudgeID, err)
	}
	return nil
}

// claimNudge решает, отправлять ли подсказку, по состоянию на сейчас. nil —
// отправлять нечего (уже обработана, неактуальна или отложена).
func (a *App) claimNudge(ctx context.Context, id int64, now time.Time) (int64, tgbotapi.Chattable, error) {
	tx, err := a.pgPool.Begin(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	row, err := nudges.LockTx(ctx, tx, id)
	if err != nil {
		return 0, nil, err
	}
	if row == nil || row.Status != "queued" {
		return 0, nil, nil // повторная доставка Kafka
	}
	facts, err := nudges.LoadFactsTx(ctx, tx, id)
	if err != nil {
		return 0, nil, err
	}
	switch d := nudges.Decide(facts, now); d.Action {
	case nudges.Skip:
		if err := nudges.SkipTx(ctx, tx, id, d.Reason); err != nil {
			return 0, nil, err
		}
		return 0, nil, tx.Commit(ctx)
	case nudges.Wait:
		if err := nudges.PostponeTx(ctx, tx, id, d.Reason, now.Add(d.Delay)); err != nil {
			return 0, nil, err
		}
		return 0, nil, tx.Commit(ctx)
	}
	text, buttons := nudges.Message(facts, now)
	if err := nudges.StartSendingTx(ctx, tx, id); err != nil {
		return 0, nil, err
	}
	msg := tgbotapi.NewMessage(facts.TelegramID, text)
	msg.ParseMode = "Markdown"
	msg.ReplyMarkup = notificationButtons(buttons)
	return facts.TelegramID, msg, tx.Commit(ctx)
}

// notificationButtons — inline-клавиатура сообщения, по кнопке в строке.
func notificationButtons(buttons []kafkacontracts.TgInlineButton) tgbotapi.InlineKeyboardMarkup {
	rows := make([][]tgbotapi.InlineKeyboardButton, 0, len(buttons))
	for _, b := range buttons {
		rows = append(rows, tgbotapi.NewInlineKeyboardRow(actionButton(b.Text, b.Action)))
	}
	return tgbotapi.NewInlineKeyboardMarkup(rows...)
}

type sendOutcome int

const (
	sendUncertain sendOutcome = iota
	sendOK
	sendRejected
	sendNotAccepted
)

// classifySend отличает отказ Telegram от потерянного ответа.
func classifySend(err error) (outcome sendOutcome, reason string, retry time.Duration) {
	if err == nil {
		return sendOK, "", 0
	}
	var api *tgbotapi.Error
	if errors.As(err, &api) {
		switch {
		case api.Code == 429 || api.RetryAfter > 0:
			return sendNotAccepted, "rate_limited", time.Duration(max(api.RetryAfter, 1))*time.Second + time.Second
		case api.Code >= 500:
			return sendUncertain, fmt.Sprintf("telegram_%d", api.Code), 0
		default:
			return sendRejected, fmt.Sprintf("telegram_%d", api.Code), 0
		}
	}
	// Соединение (напрямую или через прокси) не установлено — запрос до Telegram
	// не дошёл.
	var op *net.OpError
	var dns *net.DNSError
	if errors.As(err, &dns) || (errors.As(err, &op) && (op.Op == "dial" || op.Op == "proxyconnect")) {
		return sendNotAccepted, "no_connection", time.Minute
	}
	return sendUncertain, "no_response", 0
}

// noteUndeliverable запоминает, что бот заблокирован: подсказки такому
// человеку больше не планируются, пока он сам не напишет.
func (a *App) noteUndeliverable(ctx context.Context, chatID int64, err error) {
	if a.accounts == nil || err == nil {
		return
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "bot was blocked by the user") && !strings.Contains(msg, "user is deactivated") {
		return
	}
	if err := a.accounts.SetBotBlocked(ctx, chatID, true); err != nil {
		log.Printf("[tg-bot] save bot blocked failed chat=%d: %v", chatID, err)
	}
}
