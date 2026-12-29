package webauth

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"vpn-platform/internal/accounts"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Подтверждение кодом.
//
//   почта     сайт создаёт запрос и сам отправляет код на адрес;
//   Telegram  сайт создаёт запрос и показывает ссылку на бота. Кто её открыл,
//             бот узнаёт из события Telegram и присылает код этому человеку.
//
// В обоих случаях код вводится в том браузере, где операция начата. Код связан
// с назначением, адресатом и запросом: он входит в HMAC вместе с ними, поэтому
// код входа не подойдёт для привязки, а код из другого запроса — для этого.
// ============================================================================

// Kind — канал подтверждения.
type Kind string

const (
	KindEmail    Kind = "email"
	KindTelegram Kind = "telegram"
)

// Purpose — что подтверждается.
type Purpose string

const (
	// PurposeLogin — вход; если аккаунта ещё нет, он создаётся.
	PurposeLogin Purpose = "login"
	// PurposeLink — привязка второго способа входа к аккаунту сессии.
	PurposeLink Purpose = "link"
	// PurposeReauth — повторное подтверждение перед важным действием.
	PurposeReauth Purpose = "reauth"
)

const (
	// CodeTTL — сколько действует код и ожидание перехода в бота.
	CodeTTL = 10 * time.Minute
	// ResendDelay — пауза перед повторной отправкой.
	ResendDelay = time.Minute
	maxAttempts = 5
	maxSends    = 5
	// startPrefix отличает запрос сайта от остальных параметров /start.
	startPrefix = "w"
)

var (
	// ErrGone — запроса нет, он завершён, просрочен или начат в другом
	// браузере. Причина не уточняется: она помогла бы только подбирающему.
	ErrGone = errors.New("challenge is not active")
	// ErrWrongCode — код не подошёл, попытки ещё есть.
	ErrWrongCode = errors.New("wrong code")
	// ErrTooMany — попытки или повторные отправки закончились.
	ErrTooMany = errors.New("too many attempts")
	// ErrTooSoon — повторная отправка раньше срока.
	ErrTooSoon = errors.New("resend is not allowed yet")
	// ErrOtherUser — запрос уже открыт другим Telegram.
	ErrOtherUser = errors.New("challenge belongs to another telegram user")
)

// Challenge — запрос подтверждения.
type Challenge struct {
	ID           string
	Kind         Kind
	Purpose      Purpose
	AccountID    int64
	SessionID    int64
	Email        accounts.Email
	UsernameHint string
	Telegram     accounts.Profile
	ClientLabel  string
	Status       string
	Attempts     int
	Sends        int
	LastSentAt   time.Time
	ExpiresAt    time.Time

	codeHash []byte
}

// ResendIn — сколько ждать до повторной отправки.
func (c *Challenge) ResendIn(now time.Time) time.Duration {
	if c.LastSentAt.IsZero() {
		return 0
	}
	return max(0, c.LastSentAt.Add(ResendDelay).Sub(now))
}

// AttemptsLeft — сколько попыток ввода осталось.
func (c *Challenge) AttemptsLeft() int { return max(0, maxAttempts-c.Attempts) }

// Repository хранит запросы подтверждения.
type Repository struct {
	pool *pgxpool.Pool
	keys *Keys
}

func NewRepository(pool *pgxpool.Pool, keys *Keys) *Repository {
	return &Repository{pool: pool, keys: keys}
}

// Start — параметры новой операции. AccountID и SessionID обязательны для
// привязки и повторного подтверждения.
type Start struct {
	Purpose     Purpose
	Browser     string
	AccountID   int64
	SessionID   int64
	ClientLabel string
}

// StartEmail создаёт запрос и возвращает код для письма.
func (r *Repository) StartEmail(ctx context.Context, s Start, email accounts.Email) (*Challenge, string, error) {
	id, code := uuid.NewString(), newCode()
	ch, err := r.create(ctx, s, KindEmail, `
		INSERT INTO web_auth_challenges
			(id, kind, purpose, browser_hash, account_id, session_id, client_label, expires_at,
			 email, email_key, code_hash, status, sends, last_sent_at)
		VALUES ($1, 'email', $2, $3, NULLIF($4::bigint, 0), NULLIF($5::bigint, 0), $6, now() + $7::interval,
		        $8, $9, $10, 'code_sent', 1, now())
		RETURNING `+challengeColumns,
		id, string(s.Purpose), HashToken(s.Browser), s.AccountID, s.SessionID, s.ClientLabel, interval(CodeTTL),
		email.Address, email.Key, r.codeHash(id, KindEmail, s.Purpose, email.Key, code))
	if err != nil {
		return nil, "", err
	}
	return ch, code, nil
}

// StartTelegram создаёт запрос и возвращает параметр ссылки на бота
// (https://t.me/<бот>?start=<параметр>).
func (r *Repository) StartTelegram(ctx context.Context, s Start, usernameHint string) (*Challenge, string, error) {
	opaque := NewToken()
	ch, err := r.create(ctx, s, KindTelegram, `
		INSERT INTO web_auth_challenges
			(id, kind, purpose, browser_hash, account_id, session_id, client_label, expires_at,
			 request_hash, username_hint)
		VALUES ($1, 'telegram', $2, $3, NULLIF($4::bigint, 0), NULLIF($5::bigint, 0), $6, now() + $7::interval,
		        $8, $9)
		RETURNING `+challengeColumns,
		uuid.NewString(), string(s.Purpose), HashToken(s.Browser), s.AccountID, s.SessionID, s.ClientLabel, interval(CodeTTL),
		HashToken(opaque), usernameHint)
	if err != nil {
		return nil, "", err
	}
	return ch, startPrefix + opaque, nil
}

// create закрывает прежний такой же запрос этого браузера и создаёт новый:
// код, отправленный раньше, перестаёт действовать.
func (r *Repository) create(ctx context.Context, s Start, kind Kind, insert string, args ...any) (*Challenge, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
		UPDATE web_auth_challenges SET status = 'canceled', finished_at = now()
		WHERE browser_hash = $1 AND kind = $2 AND purpose = $3 AND status IN ('open', 'code_sent')
	`, HashToken(s.Browser), string(kind), string(s.Purpose)); err != nil {
		return nil, fmt.Errorf("cancel previous challenge: %w", err)
	}
	ch, err := scanChallenge(tx.QueryRow(ctx, insert, args...))
	if err != nil {
		return nil, fmt.Errorf("create challenge: %w", err)
	}
	return ch, tx.Commit(ctx)
}

// Get возвращает действующий запрос этого браузера.
func (r *Repository) Get(ctx context.Context, id, browser string) (*Challenge, error) {
	return scanChallenge(r.pool.QueryRow(ctx, `
		SELECT `+challengeColumns+` FROM web_auth_challenges
		WHERE id = $1 AND browser_hash = $2 AND status IN ('open', 'code_sent') AND expires_at > now()
	`, parseID(id), HashToken(browser)))
}

// ResendEmail выпускает новый код для письма; прежний перестаёт действовать.
func (r *Repository) ResendEmail(ctx context.Context, id, browser string) (*Challenge, string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ch, err := lockChallenge(ctx, tx, `id = $1 AND browser_hash = $2 AND kind = 'email'`, parseID(id), HashToken(browser))
	if err != nil {
		return nil, "", err
	}
	code, err := r.issueTx(ctx, tx, ch, ch.Email.Key)
	if err != nil {
		return ch, "", err
	}
	return ch, code, tx.Commit(ctx)
}

// Opened — что бот показывает тому, кто открыл ссылку с сайта.
type Opened struct {
	*Challenge
	Code string
	// AccountEmail — почта аккаунта, к которому привязывается Telegram.
	AccountEmail string
}

// IsStartParam сообщает, что параметр /start — запрос с сайта.
func IsStartParam(arg string) bool {
	return len(arg) == len(startPrefix)+43 && strings.HasPrefix(arg, startPrefix)
}

// OpenTelegram вызывает бот, получив /start с запросом сайта. p — отправитель
// из события Telegram. Возвращает код для сообщения. ErrTooSoon: код уже
// отправлен этому человеку только что, он в предыдущем сообщении.
func (r *Repository) OpenTelegram(ctx context.Context, arg string, p accounts.Profile) (*Opened, error) {
	if !IsStartParam(arg) || !accounts.IsTelegramID(p.TelegramID) {
		return nil, ErrGone
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	ch, err := lockChallenge(ctx, tx, `request_hash = $1`, HashToken(strings.TrimPrefix(arg, startPrefix)))
	if err != nil {
		return nil, err
	}
	// Ссылку мог открыть и другой человек. Запрос остаётся за первым: иначе
	// код можно было бы перехватить, открыв ссылку следом.
	if ch.Telegram.TelegramID != 0 && ch.Telegram.TelegramID != p.TelegramID {
		return nil, ErrOtherUser
	}
	out := &Opened{Challenge: ch}
	if ch.AccountID != 0 {
		var ownerTelegram int64
		if err := tx.QueryRow(ctx, `
			SELECT COALESCE(telegram_id, 0), COALESCE(email, '') FROM accounts WHERE account_id = $1
		`, ch.AccountID).Scan(&ownerTelegram, &out.AccountEmail); err != nil {
			return nil, fmt.Errorf("load challenge account: %w", err)
		}
		// Подтвердить аккаунт может только его Telegram.
		if ch.Purpose == PurposeReauth && ownerTelegram != p.TelegramID {
			return nil, ErrOtherUser
		}
	}
	ch.Telegram = p
	if out.Code, err = r.issueTx(ctx, tx, ch, strconv.FormatInt(p.TelegramID, 10)); err != nil {
		return out, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE web_auth_challenges
		SET telegram_id = $2, tg_username = $3, tg_first_name = $4, tg_last_name = $5
		WHERE id = $1
	`, ch.ID, p.TelegramID, p.Username, p.FirstName, p.LastName); err != nil {
		return nil, fmt.Errorf("save challenge telegram: %w", err)
	}
	return out, tx.Commit(ctx)
}

// ForgetSend разрешает повторить отправку сразу: сообщение с кодом не дошло.
func (r *Repository) ForgetSend(ctx context.Context, id string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE web_auth_challenges SET last_sent_at = NULL WHERE id = $1 AND status = 'code_sent'
	`, parseID(id))
	if err != nil {
		return fmt.Errorf("forget code send: %w", err)
	}
	return nil
}

// issueTx выпускает новый код и записывает его хеш поверх прежнего.
func (r *Repository) issueTx(ctx context.Context, tx pgx.Tx, ch *Challenge, recipient string) (string, error) {
	if ch.ResendIn(time.Now()) > 0 {
		return "", ErrTooSoon
	}
	if ch.Sends >= maxSends || ch.Attempts >= maxAttempts {
		return "", ErrTooMany
	}
	code := newCode()
	err := tx.QueryRow(ctx, `
		UPDATE web_auth_challenges
		SET code_hash = $2, status = 'code_sent', sends = sends + 1, last_sent_at = now(),
		    expires_at = now() + $3::interval
		WHERE id = $1
		RETURNING sends, last_sent_at, expires_at
	`, ch.ID, r.codeHash(ch.ID, ch.Kind, ch.Purpose, recipient, code), interval(CodeTTL)).
		Scan(&ch.Sends, &ch.LastSentAt, &ch.ExpiresAt)
	if err != nil {
		return "", fmt.Errorf("issue code: %w", err)
	}
	ch.Status = "code_sent"
	return code, nil
}

// Verify проверяет код и выполняет apply в той же транзакции: код гасится
// вместе с результатом (вход, привязка) или не гасится вовсе. Неверный код
// расходует попытку. При ErrWrongCode возвращается запрос с остатком попыток.
//
// sessionID — текущая сессия браузера (0 — нет). Привязку и повторное
// подтверждение может завершить только та сессия, которая их начала.
func (r *Repository) Verify(ctx context.Context, id, browser string, sessionID int64, code string,
	apply func(context.Context, pgx.Tx, *Challenge) error,
) (*Challenge, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	ch, err := lockChallenge(ctx, tx, `id = $1 AND browser_hash = $2 AND status = 'code_sent'`, parseID(id), HashToken(browser))
	if err != nil {
		return nil, err
	}
	if ch.Purpose != PurposeLogin && ch.SessionID != sessionID {
		return nil, ErrGone
	}
	if ch.Attempts >= maxAttempts {
		return ch, ErrTooMany
	}
	recipient := ch.Email.Key
	if ch.Kind == KindTelegram {
		recipient = strconv.FormatInt(ch.Telegram.TelegramID, 10)
	}
	if subtle.ConstantTimeCompare(ch.codeHash, r.codeHash(ch.ID, ch.Kind, ch.Purpose, recipient, code)) != 1 {
		if _, err := tx.Exec(ctx, `UPDATE web_auth_challenges SET attempts = attempts + 1 WHERE id = $1`, ch.ID); err != nil {
			return nil, fmt.Errorf("count attempt: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		if ch.Attempts++; ch.Attempts >= maxAttempts {
			return ch, ErrTooMany
		}
		return ch, ErrWrongCode
	}
	if _, err := tx.Exec(ctx, `
		UPDATE web_auth_challenges SET status = 'used', code_hash = NULL, finished_at = now() WHERE id = $1
	`, ch.ID); err != nil {
		return nil, fmt.Errorf("use challenge: %w", err)
	}
	if err := apply(ctx, tx, ch); err != nil {
		return nil, err
	}
	return ch, tx.Commit(ctx)
}

// Cancel прекращает запрос: пользователь передумал или письмо не отправлено.
func (r *Repository) Cancel(ctx context.Context, id, browser string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE web_auth_challenges SET status = 'canceled', finished_at = now()
		WHERE id = $1 AND browser_hash = $2 AND status IN ('open', 'code_sent')
	`, parseID(id), HashToken(browser))
	if err != nil {
		return fmt.Errorf("cancel challenge: %w", err)
	}
	return nil
}

func (r *Repository) codeHash(id string, kind Kind, purpose Purpose, recipient, code string) []byte {
	return mac(r.keys.code, id, string(kind), string(purpose), recipient, code)
}

const challengeColumns = `id::text, kind, purpose, COALESCE(account_id, 0), COALESCE(session_id, 0),
	COALESCE(email, ''), COALESCE(email_key, ''), username_hint,
	COALESCE(telegram_id, 0), tg_username, tg_first_name, tg_last_name,
	client_label, status, attempts, sends, COALESCE(last_sent_at, 'epoch'::timestamptz), expires_at, code_hash`

func lockChallenge(ctx context.Context, tx pgx.Tx, where string, args ...any) (*Challenge, error) {
	return scanChallenge(tx.QueryRow(ctx, `
		SELECT `+challengeColumns+` FROM web_auth_challenges
		WHERE status IN ('open', 'code_sent') AND expires_at > now() AND `+where+`
		FOR UPDATE`, args...))
}

func scanChallenge(row pgx.Row) (*Challenge, error) {
	var c Challenge
	var kind, purpose string
	err := row.Scan(&c.ID, &kind, &purpose, &c.AccountID, &c.SessionID,
		&c.Email.Address, &c.Email.Key, &c.UsernameHint,
		&c.Telegram.TelegramID, &c.Telegram.Username, &c.Telegram.FirstName, &c.Telegram.LastName,
		&c.ClientLabel, &c.Status, &c.Attempts, &c.Sends, &c.LastSentAt, &c.ExpiresAt, &c.codeHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrGone
	}
	if err != nil {
		return nil, fmt.Errorf("scan challenge: %w", err)
	}
	c.Kind, c.Purpose = Kind(kind), Purpose(purpose)
	if c.LastSentAt.Unix() == 0 {
		c.LastSentAt = time.Time{}
	}
	return &c, nil
}

// parseID превращает неверный идентификатор в заведомо отсутствующий.
func parseID(s string) uuid.UUID {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil
	}
	return id
}

func interval(d time.Duration) string { return fmt.Sprintf("%d seconds", int(d.Seconds())) }
