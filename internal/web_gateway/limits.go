package web_gateway

import (
	"context"
	"fmt"
	"time"

	"vpn-platform/internal/webauth"

	"github.com/jackc/pgx/v5/pgxpool"
)

// limiter считает обращения за окно фиксированной длины. Субъект (адрес, почта,
// аккаунт) хранится хешем с ключом.
type limiter struct {
	pool *pgxpool.Pool
	keys *webauth.Keys
}

// limit — ограничение.
type limit struct {
	name   string
	max    int
	window time.Duration
}

// Пороги по сети рассчитаны на мобильных операторов: за одним адресом там сотни
// людей. Они сдерживают перебор, а человека на входе не останавливают.
var (
	limitMailPerAddress  = limit{"mail-address-hour", 5, time.Hour}
	limitMailPerDay      = limit{"mail-address-day", 15, 24 * time.Hour}
	limitMailPerNetwork  = limit{"mail-network", 60, time.Hour}
	limitMailTotal       = limit{"mail-total", 600, time.Hour}
	limitTelegramNetwork = limit{"telegram-network", 120, time.Hour}
	// Коды, которые бот отправляет по имени. Имя на сайте может ввести кто угодно,
	// поэтому сообщений одному человеку немного. Когда они закончились, вход не
	// закрывается: остаётся ссылка на бота.
	limitCodesPerName    = limit{"telegram-name-hour", 5, time.Hour}
	limitCodesPerDay     = limit{"telegram-name-day", 15, 24 * time.Hour}
	limitCodesPerNetwork = limit{"telegram-name-network", 60, time.Hour}
	limitCodesTotal      = limit{"telegram-name-total", 600, time.Hour}
	limitVerifyNetwork   = limit{"verify-network", 300, 10 * time.Minute}
	// Неверные коды для одного получателя (почты или имени в Telegram) за сутки:
	// каждая новая операция даёт пять попыток, и без общего порога код можно было
	// бы подбирать неделями.
	limitWrongCodes   = limit{"wrong-code-address", 30, 24 * time.Hour}
	limitTicket       = limit{"ticket-network", 600, time.Hour}
	limitTrial        = limit{"trial-account", 5, time.Hour}
	limitTrialAddress = limit{"trial-address", 5, 24 * time.Hour}
	limitCheckout     = limit{"checkout-account", 20, time.Hour}
	limitRotate       = limit{"rotate-account", 5, time.Hour}
	limitRedeem       = limit{"redeem-account", 20, time.Hour}
	limitDevices      = limit{"devices-account", 60, time.Hour}
)

// hit учитывает обращение и сообщает, укладывается ли оно в ограничение.
func (l *limiter) hit(ctx context.Context, lim limit, subject string) (bool, error) {
	var hits int
	err := l.pool.QueryRow(ctx, `
		INSERT INTO web_rate_limits (bucket, window_start) VALUES ($1, $2)
		ON CONFLICT (bucket, window_start) DO UPDATE SET hits = web_rate_limits.hits + 1
		RETURNING hits
	`, l.bucket(lim, subject), time.Now().UTC().Truncate(lim.window)).Scan(&hits)
	if err != nil {
		return false, fmt.Errorf("rate limit %s: %w", lim.name, err)
	}
	return hits <= lim.max, nil
}

// exceeded проверяет ограничение, не увеличивая счётчик.
func (l *limiter) exceeded(ctx context.Context, lim limit, subject string) (bool, error) {
	var hits int
	err := l.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(hits), 0) FROM web_rate_limits WHERE bucket = $1 AND window_start = $2
	`, l.bucket(lim, subject), time.Now().UTC().Truncate(lim.window)).Scan(&hits)
	if err != nil {
		return false, fmt.Errorf("rate limit %s: %w", lim.name, err)
	}
	return hits >= lim.max, nil
}

func (l *limiter) bucket(lim limit, subject string) []byte {
	return l.keys.Digest("limit/"+lim.name, subject)
}
