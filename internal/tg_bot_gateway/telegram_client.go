package tg_bot_gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
)

// ============================================================================
// Соединение с Telegram Bot API.
//
// Библиотека бота не ограничивает время запроса: соединение, на котором
// собеседник замолчал, остановило бы отправку уведомлений навсегда. И она
// возвращает ошибку сети вместе с адресом запроса, а в нём — токен бота: так он
// попадал в журнал и в DLT.
// ============================================================================

const (
	telegramTimeout = 30 * time.Second
	// pollTimeout больше времени, которое Telegram держит getUpdates (60 с).
	pollTimeout = 90 * time.Second
)

type telegramHTTP struct{ client *http.Client }

func newTelegramHTTP() *telegramHTTP { return &telegramHTTP{client: &http.Client{}} }

// Do выполняет запрос с ограничением по времени. Токена в ошибке нет.
func (t *telegramHTTP) Do(req *http.Request) (*http.Response, error) {
	timeout := telegramTimeout
	if strings.HasSuffix(req.URL.Path, "/getUpdates") {
		timeout = pollTimeout
	}
	ctx, cancel := context.WithTimeout(req.Context(), timeout)
	resp, err := t.client.Do(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, withoutToken(err)
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

// cancelOnClose освобождает таймер запроса, когда ответ прочитан.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelOnClose) Close() error {
	defer b.cancel()
	return b.ReadCloser.Close()
}

// withoutToken оставляет от адреса в ошибке только название метода.
func withoutToken(err error) error {
	var u *url.Error
	if errors.As(err, &u) {
		u.URL = "telegram:" + path.Base(u.URL)
	}
	return err
}

// webhookSecret — значение, которым Telegram подписывает свои запросы к боту.
// Адрес приёма открыт в интернет, поэтому без подписи он не работает: если
// TG_WEBHOOK_SECRET не задан, секрет выводится из токена бота.
func webhookSecret(configured, botToken string) string {
	if configured != "" {
		return configured
	}
	mac := hmac.New(sha256.New, []byte(botToken))
	mac.Write([]byte("house-vpn/telegram-webhook"))
	return hex.EncodeToString(mac.Sum(nil))
}
