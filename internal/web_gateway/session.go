package web_gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"vpn-platform/internal/webauth"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Сессии. Токен — 256 случайных бит в cookie, в базе — его SHA-256. Cookie с
// приставкой __Host- принимается только по HTTPS, только с этого домена и не
// доступна скриптам.
// ============================================================================

const (
	cookieSession = "__Host-hv_session"
	// cookieBrowser связывает код с браузером, начавшим вход.
	cookieBrowser = "__Host-hv_auth"
	// cookieDevice — для правила «один пробный период на устройство».
	cookieDevice = "__Host-hv_device"

	sessionTTL  = 90 * 24 * time.Hour
	sessionIdle = 30 * 24 * time.Hour
	browserTTL  = 24 * time.Hour
	deviceTTL   = 400 * 24 * time.Hour
	// confirmFor — сколько действует последнее подтверждение кодом. Привязка
	// второго способа входа после этого просит подтвердить себя ещё раз.
	confirmFor = 15 * time.Minute
)

// session — вошедший пользователь.
type session struct {
	ID          int64
	AccountID   int64
	ConfirmedAt time.Time
}

func (s *session) confirmed(now time.Time) bool { return now.Sub(s.ConfirmedAt) < confirmFor }

func setCookie(w http.ResponseWriter, name, value string, ttl time.Duration) {
	c := &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: int(ttl.Seconds()),
		Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	}
	if value == "" {
		c.MaxAge = -1
	}
	http.SetCookie(w, c)
}

// cookieToken читает случайное значение из cookie. Постороннее отбрасывается.
func cookieToken(r *http.Request, name string) string {
	c, err := r.Cookie(name)
	if err != nil || len(c.Value) != 43 {
		return ""
	}
	return c.Value
}

// ensureToken возвращает значение cookie, а если его нет — создаёт.
func ensureToken(w http.ResponseWriter, r *http.Request, name string, ttl time.Duration) string {
	v := cookieToken(r, name)
	if v == "" {
		v = webauth.NewToken()
	}
	setCookie(w, name, v, ttl)
	return v
}

// createSessionTx открывает сессию и возвращает токен для cookie.
func createSessionTx(ctx context.Context, tx pgx.Tx, accountID int64, clientLabel string) (string, error) {
	token := webauth.NewToken()
	if _, err := tx.Exec(ctx, `
		INSERT INTO web_sessions (token_hash, account_id, client_label, expires_at)
		VALUES ($1, $2, $3, now() + $4::interval)
	`, webauth.HashToken(token), accountID, clientLabel, seconds(sessionTTL)); err != nil {
		return "", fmt.Errorf("create session: %w", err)
	}
	return token, nil
}

// rotateSessionTx меняет токен сессии после изменения прав: старое значение
// cookie, если его успели узнать, перестаёт действовать.
func rotateSessionTx(ctx context.Context, tx pgx.Tx, id, accountID int64) (string, error) {
	token := webauth.NewToken()
	tag, err := tx.Exec(ctx, `
		UPDATE web_sessions SET token_hash = $2, account_id = $3, confirmed_at = now(), last_seen_at = now()
		WHERE id = $1 AND revoked_at IS NULL
	`, id, webauth.HashToken(token), accountID)
	if err != nil {
		return "", fmt.Errorf("rotate session: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return "", errSignedOut
	}
	return token, nil
}

// loadSession находит сессию по cookie. nil — не вошёл.
func (a *App) loadSession(ctx context.Context, r *http.Request) (*session, error) {
	token := cookieToken(r, cookieSession)
	if token == "" {
		return nil, nil
	}
	var (
		s        session
		lastSeen time.Time
		merged   int64
	)
	err := a.pool.QueryRow(ctx, `
		SELECT s.id, s.account_id, s.confirmed_at, s.last_seen_at, COALESCE(a.merged_into, 0)
		FROM web_sessions s JOIN accounts a ON a.account_id = s.account_id
		WHERE s.token_hash = $1 AND s.revoked_at IS NULL AND s.expires_at > now()
		  AND s.last_seen_at > now() - $2::interval
	`, webauth.HashToken(token), seconds(sessionIdle)).Scan(&s.ID, &s.AccountID, &s.ConfirmedAt, &lastSeen, &merged)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load session: %w", err)
	}
	// Аккаунт поглощён при связывании, сделанном в другой сессии.
	for merged != 0 {
		acc, err := a.accounts.Get(ctx, merged)
		if err != nil {
			return nil, err
		}
		s.AccountID, merged = acc.ID, acc.MergedInto
	}
	if time.Since(lastSeen) > 5*time.Minute {
		if _, err := a.pool.Exec(ctx,
			`UPDATE web_sessions SET last_seen_at = now(), account_id = $2 WHERE id = $1`, s.ID, s.AccountID); err != nil {
			return nil, fmt.Errorf("touch session: %w", err)
		}
	}
	return &s, nil
}

// revokeSessions завершает одну сессию аккаунта (id != 0) или все, кроме keep.
func (a *App) revokeSessions(ctx context.Context, accountID, id, keep int64) error {
	_, err := a.pool.Exec(ctx, `
		UPDATE web_sessions SET revoked_at = now()
		WHERE account_id = $1 AND revoked_at IS NULL AND ($2::bigint = 0 OR id = $2) AND id <> $3
	`, accountID, id, keep)
	if err != nil {
		return fmt.Errorf("revoke sessions: %w", err)
	}
	return nil
}

func seconds(d time.Duration) string { return fmt.Sprintf("%d seconds", int(d.Seconds())) }
