package tg_bot_gateway

import (
	"context"
	"log"
	"time"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// ============================================================================
// Сверка имён пользователей Telegram.
//
// Код с сайта бот отправляет владельцу введённого имени (deliverSiteCode), а
// ищет его среди своих пользователей. Имя приходит вместе с сообщением, поэтому
// у того, кто давно не писал, его может не быть, или оно уже другое. Найти
// человека по имени Bot API не умеет, а сообщить нынешнее имя по номеру чата —
// умеет (getChat). Раз в сутки бот обходит тех, кто за это время не писал.
// ============================================================================

const (
	nameCheckAge   = 24 * time.Hour
	nameCheckBatch = 100
	// Около трёх запросов в секунду: сообщениям людям обход не мешает.
	nameCheckPause = 350 * time.Millisecond
	nameCheckIdle  = 10 * time.Minute
)

func (a *App) checkNamesLoop(ctx context.Context) {
	if a.site == nil || a.accounts == nil {
		return // без сайта имена не нужны
	}
	for {
		wait, err := a.checkNames(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("[tg-bot] check telegram names: %v", err)
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// checkNames сверяет одну порцию и сообщает, когда браться за следующую.
func (a *App) checkNames(ctx context.Context) (time.Duration, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ids, err := a.accounts.UncheckedTelegram(queryCtx, nameCheckAge, nameCheckBatch)
	if err != nil {
		return time.Minute, err
	}
	for _, id := range ids {
		chat, err := a.bot.GetChat(tgbotapi.ChatInfoConfig{ChatConfig: tgbotapi.ChatConfig{ChatID: id}})
		outcome, _, retry := classifySend(err)
		switch outcome {
		case sendOK:
			err = a.accounts.SaveTelegramName(ctx, id, chat.UserName)
		case sendRejected:
			// Этот чат боту больше не виден. Имя остаётся прежним: перед
			// отправкой кода его всё равно сверят.
			err = a.accounts.MarkTelegramChecked(ctx, id)
		default:
			return max(retry, time.Minute), err
		}
		if err != nil {
			return time.Minute, err
		}
		if !sleepCtx(ctx, nameCheckPause) {
			return 0, ctx.Err()
		}
	}
	if len(ids) < nameCheckBatch {
		return nameCheckIdle, nil
	}
	return 0, nil
}

// sleepCtx ждёт d; false — сервис останавливается.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
