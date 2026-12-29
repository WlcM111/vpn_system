package tg_bot_gateway

import (
	"context"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/webauth"
)

// ============================================================================
// Аккаунт и сайт.
//
// Номер чата — это Telegram ID собеседника. В командах другим сервисам уходит
// номер аккаунта: у пользователей бота они совпадают, а у того, кто
// зарегистрировался на сайте по почте и привязал Telegram, — нет.
// ============================================================================

// siteConfig — связь с сайтом. nil: сайт не настроен, и бот обходится без него
// (вход через бота недоступен, подключение — вручную по ссылке).
type siteConfig struct {
	publicURL string
	keys      *webauth.Keys
	auth      *webauth.Repository
}

// newSiteConfig читает WEB_PUBLIC_URL и HOUSE_WEB_SECRET. Ошибка в них не
// останавливает бота: оплата, статус и ссылки от сайта не зависят.
func (a *App) newSiteConfig() *siteConfig {
	publicURL := strings.TrimRight(strings.TrimSpace(os.Getenv("WEB_PUBLIC_URL")), "/")
	secret := strings.TrimSpace(os.Getenv("HOUSE_WEB_SECRET"))
	if a.pgPool == nil || publicURL == "" || secret == "" {
		return nil
	}
	keys, err := webauth.NewKeys(secret)
	if err != nil || !strings.HasPrefix(publicURL, "https://") {
		slog.Error("tg-bot: site integration is off, check HOUSE_WEB_SECRET and WEB_PUBLIC_URL (https)", "err", err)
		return nil
	}
	return &siteConfig{publicURL: publicURL, keys: keys, auth: webauth.NewRepository(a.pgPool, keys)}
}

// serviceBusyText — база недоступна: команду отправлять нельзя (см. account).
const serviceBusyText = "Сервис временно недоступен. Попробуйте ещё раз через минуту 🙏"

// account возвращает номер аккаунта владельца чата. false — определить не
// удалось, пользователь уже получил ответ: Telegram мог быть привязан к
// аккаунту с сайта, и команда «наугад» создала бы второй.
func (a *App) account(ctx context.Context, chatID int64) (int64, bool) {
	if a.accounts == nil {
		return chatID, true // mock-режим без базы
	}
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id, err := a.accounts.ResolveTelegram(queryCtx, chatID)
	if err != nil {
		log.Printf("[tg-bot] resolve account failed chat=%d: %v", chatID, err)
		a.sendText(chatID, serviceBusyText, mainMenuKeyboard())
		return 0, false
	}
	return id, true
}

// accessState — что показать на шаге подключения.
type accessState struct {
	Active    bool
	TrialUsed bool
}

// loadAccess читает состояние доступа. Без базы и при ошибке считает доступ
// действующим: страница подключения всё равно проверит его сама.
func (a *App) loadAccess(ctx context.Context, accountID int64) accessState {
	if a.pgPool == nil {
		return accessState{Active: true}
	}
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var st accessState
	err := a.pgPool.QueryRow(queryCtx, `
		SELECT COALESCE(bool_or(
		           (status IN ('trial', 'active') AND expires_at > now())
		           OR (status = 'grace' AND grace_until > now())), false),
		       COALESCE(bool_or(trial_used), false)
		FROM user_subscriptions WHERE telegram_id = $1
	`, accountID).Scan(&st.Active, &st.TrialUsed)
	if err != nil {
		log.Printf("[tg-bot] load access failed account=%d: %v", accountID, err)
		return accessState{Active: true}
	}
	return st
}

// logText — текст сообщения для лога. Туда попадают только команды и кнопки:
// человек может прислать боту свою ссылку, код или личные данные.
func logText(text string) string {
	switch {
	case strings.HasPrefix(text, "/start "):
		if webauth.IsStartParam(strings.TrimSpace(strings.TrimPrefix(text, "/start "))) {
			return "/start <site request>"
		}
		return text
	case strings.HasPrefix(text, "/start"), isMenuButton(text):
		return text
	case text == "":
		return ""
	}
	return "<free text>"
}

// isMenuButton сообщает, что текст — подпись кнопки бота.
func isMenuButton(text string) bool {
	for _, k := range allKeyboards() {
		for _, row := range k.Keyboard {
			for _, b := range row {
				if b.Text == text {
					return true
				}
			}
		}
	}
	switch text {
	case btnDownloadVPN, btnClientHapp, btnClientXray, btnCancelSub, btnBindCard, btnUnbindCard:
		return true
	}
	return false
}

// profileOf переводит отправителя события Telegram в профиль аккаунта.
func profileOf(id int64, username, firstName, lastName string) accounts.Profile {
	return accounts.Profile{
		TelegramID: id,
		Username:   strings.TrimSpace(username),
		FirstName:  strings.TrimSpace(firstName),
		LastName:   strings.TrimSpace(lastName),
	}
}
