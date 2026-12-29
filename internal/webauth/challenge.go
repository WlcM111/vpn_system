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
//   Telegram  сайт создаёт запрос и просит бота прислать код владельцу
//             введённого имени (или привязанному Telegram — для повторного
//             подтверждения). Бот находит его среди своих пользователей.
//             Запасной путь — ссылка на бота: кто её открыл, бот узнаёт из
//             события Telegram и присылает код этому человеку.
//
// Имя только подсказывает, кому отправить код. Аккаунт открывается тот, чей
// Telegram получил код и подтвердил его, — даже если имя было чужим.
//
// Во всех случаях код вводится в том браузере, где операция начата. Код связан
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
	// Direct — код отправляет бот по просьбе сайта, без перехода по ссылке.
	// AskedAt и Asks — последняя такая просьба и сколько их было.
	Direct  bool
	AskedAt time.Time
	Asks    int

	// picked — Telegram выбран по имени, а не переходом по ссылке.
	picked   bool
	codeHash []byte
}

// ByRequest — код отправляет (или отправил бы) бот по просьбе сайта. false —
// получатель сам открыл ссылку.
func (c *Challenge) ByRequest() bool { return c.Direct && (c.picked || c.Telegram.TelegramID == 0) }

// ResendIn — сколько ждать до повторной отправки. У запроса с Direct отсчёт идёт
// от просьбы: по отсчёту от отправки было бы видно, нашёлся ли получатель.
func (c *Challenge) ResendIn(now time.Time) time.Duration {
	last := c.LastSentAt
	if c.Direct {
		last = c.AskedAt
	}
	return pause(last, now)
}

func pause(last, now time.Time) time.Duration {
	if last.IsZero() {
		return 0
	}
	return max(0, last.Add(ResendDelay).Sub(now))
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
// (https://t.me/<бот>?start=<параметр>). direct — сайт сразу просит бота
// отправить код: владельцу usernameHint, а для повторного подтверждения —
// Telegram аккаунта.
func (r *Repository) StartTelegram(ctx context.Context, s Start, usernameHint string, direct bool) (*Challenge, string, error) {
	opaque := NewToken()
	ch, err := r.create(ctx, s, KindTelegram, `
		INSERT INTO web_auth_challenges
			(id, kind, purpose, browser_hash, account_id, session_id, client_label, expires_at,
			 request_hash, username_hint, direct, asked_at, asks)
		VALUES ($1, 'telegram', $2, $3, NULLIF($4::bigint, 0), NULLIF($5::bigint, 0), $6, now() + $7::interval,
		        $8, $9, $10, CASE WHEN $10 THEN now() END, $10::int)
		RETURNING `+challengeColumns,
		uuid.NewString(), string(s.Purpose), HashToken(s.Browser), s.AccountID, s.SessionID, s.ClientLabel, interval(CodeTTL),
		HashToken(opaque), usernameHint, direct)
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
	code, err := r.issueTx(ctx, tx, ch, ch.Email.Key, true)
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
	if ch.Telegram.TelegramID != 0 && ch.Telegram.TelegramID != p.TelegramID {
		// Ссылку мог открыть и другой человек. Запрос остаётся за первым: иначе
		// код можно было бы перехватить, открыв ссылку следом.
		if !ch.picked {
			return nil, ErrOtherUser
		}
		// Код ушёл владельцу введённого имени, а ссылку открыл другой Telegram:
		// в имени ошиблись. Ссылка видна только в браузере, начавшем вход,
		// поэтому запрос переходит к нему, а прежний код перестаёт действовать.
		// Пауза относилась к прежнему получателю.
		ch.LastSentAt = time.Time{}
	}
	ch.picked = false
	out, err := r.issueToTx(ctx, tx, ch, p, true)
	if err != nil {
		return out, err
	}
	return out, tx.Commit(ctx)
}

// issueToTx выпускает код для Telegram p и закрепляет за ним запрос. Просьба
// сайта, если она была, этим выполнена: второй код бот по ней не отправит.
func (r *Repository) issueToTx(ctx context.Context, tx pgx.Tx, ch *Challenge, p accounts.Profile, extend bool) (*Opened, error) {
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
	var err error
	if out.Code, err = r.issueTx(ctx, tx, ch, strconv.FormatInt(p.TelegramID, 10), extend); err != nil {
		return out, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE web_auth_challenges
		SET telegram_id = $2, tg_username = $3, tg_first_name = $4, tg_last_name = $5,
		    picked = $6, answered = asks
		WHERE id = $1
	`, ch.ID, p.TelegramID, p.Username, p.FirstName, p.LastName, ch.picked); err != nil {
		return nil, fmt.Errorf("save challenge telegram: %w", err)
	}
	return out, nil
}

// AskAgain ещё раз просит бота отправить код. Ответ одинаков, есть у бота такой
// пользователь или нет.
func (r *Repository) AskAgain(ctx context.Context, id, browser string) (*Challenge, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ch, err := lockChallenge(ctx, tx, `id = $1 AND browser_hash = $2 AND direct`, parseID(id), HashToken(browser))
	if err != nil {
		return nil, err
	}
	if ch.ResendIn(time.Now()) > 0 {
		return ch, ErrTooSoon
	}
	if ch.Asks >= maxSends || ch.Attempts >= maxAttempts {
		return ch, ErrTooMany
	}
	if err := tx.QueryRow(ctx, `
		UPDATE web_auth_challenges SET asks = asks + 1, asked_at = now(), expires_at = now() + $2::interval
		WHERE id = $1
		RETURNING asks, asked_at, expires_at
	`, ch.ID, interval(CodeTTL)).Scan(&ch.Asks, &ch.AskedAt, &ch.ExpiresAt); err != nil {
		return nil, fmt.Errorf("ask for a code: %w", err)
	}
	return ch, tx.Commit(ctx)
}

// Recipients — кому бот может отправить код по просьбе сайта. ByName — получатели
// найдены по имени из базы: перед отправкой его нужно сверить с Telegram, имя
// могло смениться и перейти другому человеку.
type Recipients struct {
	Challenge *Challenge
	Telegram  []int64
	ByName    bool
}

// unanswered — просьба, на которую бот ещё не ответил.
const unanswered = `direct AND answered < asks`

// FindRecipients вызывает бот, получив просьбу сайта. ErrGone — отвечать нечего:
// запрос завершён, просрочен или код по нему уже отправлен.
func (r *Repository) FindRecipients(ctx context.Context, id string) (*Recipients, error) {
	ch, err := scanChallenge(r.pool.QueryRow(ctx, `
		SELECT `+challengeColumns+` FROM web_auth_challenges
		WHERE id = $1 AND status IN ('open', 'code_sent') AND expires_at > now() AND `+unanswered, parseID(id)))
	if err != nil {
		return nil, err
	}
	out := &Recipients{Challenge: ch}
	q, arg := `SELECT telegram_id FROM accounts WHERE account_id = $1 AND telegram_id IS NOT NULL`, any(ch.AccountID)
	switch {
	case ch.Telegram.TelegramID != 0 && !ch.picked:
		// Ссылку уже открыли: дальше код получает тот, кто её открыл.
		out.Telegram = []int64{ch.Telegram.TelegramID}
		return out, nil
	case ch.Purpose != PurposeReauth:
		out.ByName = true
		q, arg = `
			SELECT telegram_id FROM telegram_users
			WHERE username IS NOT NULL AND lower(username) = lower($1)
			ORDER BY last_seen_at DESC NULLS LAST LIMIT 5`, ch.UsernameHint
	}
	rows, err := r.pool.Query(ctx, q, arg)
	if err != nil {
		return nil, fmt.Errorf("find code recipient: %w", err)
	}
	if out.Telegram, err = pgx.CollectRows(rows, pgx.RowTo[int64]); err != nil {
		return nil, fmt.Errorf("find code recipient: %w", err)
	}
	return out, nil
}

// IssueDirect выпускает код для получателя, которого нашёл бот. На одну просьбу
// сайта — один код, сколько бы раз ни пришло сообщение.
func (r *Repository) IssueDirect(ctx context.Context, id string, p accounts.Profile) (*Opened, error) {
	if !accounts.IsTelegramID(p.TelegramID) {
		return nil, ErrGone
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ch, err := lockChallenge(ctx, tx, `id = $1 AND `+unanswered, parseID(id))
	if err != nil {
		return nil, err
	}
	opened := ch.Telegram.TelegramID != 0 && !ch.picked
	if opened && ch.Telegram.TelegramID != p.TelegramID {
		return nil, ErrOtherUser
	}
	ch.picked = !opened
	// Частоту ограничивает сайт: пауза между просьбами уже выдержана.
	ch.LastSentAt = time.Time{}
	// Срок отсчитывается от просьбы и не продлевается: по сдвинувшемуся сроку на
	// сайте было бы видно, что получатель нашёлся.
	out, err := r.issueToTx(ctx, tx, ch, p, false)
	if err != nil {
		return out, err
	}
	return out, tx.Commit(ctx)
}

// Undelivered отмечает, что Telegram не принял сообщение с кодом. retry — сбой
// временный, на просьбу сайта можно ответить ещё раз. Иначе бот не может писать
// этому человеку, и запрос снова ждёт перехода по ссылке.
func (r *Repository) Undelivered(ctx context.Context, id string, retry bool) error {
	q := `
		UPDATE web_auth_challenges
		SET answered = answered - 1, sends = GREATEST(sends - 1, 0), last_sent_at = NULL
		WHERE id = $1 AND status = 'code_sent' AND answered > 0`
	if !retry {
		// picked — получателя выбрали по имени: его выбор отменяется. Тот, кто
		// открыл ссылку, остаётся владельцем запроса.
		q = `
		UPDATE web_auth_challenges
		SET last_sent_at = NULL, picked = FALSE,
		    status        = CASE WHEN picked THEN 'open' ELSE status END,
		    code_hash     = CASE WHEN picked THEN NULL ELSE code_hash END,
		    telegram_id   = CASE WHEN picked THEN NULL ELSE telegram_id END,
		    tg_username   = CASE WHEN picked THEN '' ELSE tg_username END,
		    tg_first_name = CASE WHEN picked THEN '' ELSE tg_first_name END,
		    tg_last_name  = CASE WHEN picked THEN '' ELSE tg_last_name END
		WHERE id = $1 AND status = 'code_sent'`
	}
	if _, err := r.pool.Exec(ctx, q, parseID(id)); err != nil {
		return fmt.Errorf("code is not delivered: %w", err)
	}
	return nil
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

// issueTx выпускает новый код и записывает его хеш поверх прежнего. extend —
// отсчитывать срок запроса заново.
func (r *Repository) issueTx(ctx context.Context, tx pgx.Tx, ch *Challenge, recipient string, extend bool) (string, error) {
	if pause(ch.LastSentAt, time.Now()) > 0 {
		return "", ErrTooSoon
	}
	if ch.Sends >= maxSends || ch.Attempts >= maxAttempts {
		return "", ErrTooMany
	}
	code := newCode()
	err := tx.QueryRow(ctx, `
		UPDATE web_auth_challenges
		SET code_hash = $2, status = 'code_sent', sends = sends + 1, last_sent_at = now(),
		    expires_at = CASE WHEN $4 THEN now() + $3::interval ELSE expires_at END
		WHERE id = $1
		RETURNING sends, last_sent_at, expires_at
	`, ch.ID, r.codeHash(ch.ID, ch.Kind, ch.Purpose, recipient, code), interval(CodeTTL), extend).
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
// Запрос с Direct принимает ввод и тогда, когда код отправить было некому: он
// просто не подходит. По другому ответу было бы видно, что такого пользователя
// у бота нет.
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

	ch, err := lockChallenge(ctx, tx, `id = $1 AND browser_hash = $2 AND (status = 'code_sent' OR direct)`,
		parseID(id), HashToken(browser))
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
	client_label, status, attempts, sends, COALESCE(last_sent_at, 'epoch'::timestamptz), expires_at, code_hash,
	direct, COALESCE(asked_at, 'epoch'::timestamptz), asks, picked`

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
		&c.ClientLabel, &c.Status, &c.Attempts, &c.Sends, &c.LastSentAt, &c.ExpiresAt, &c.codeHash,
		&c.Direct, &c.AskedAt, &c.Asks, &c.picked)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrGone
	}
	if err != nil {
		return nil, fmt.Errorf("scan challenge: %w", err)
	}
	c.Kind, c.Purpose = Kind(kind), Purpose(purpose)
	for _, t := range []*time.Time{&c.LastSentAt, &c.AskedAt} {
		if t.Unix() == 0 {
			*t = time.Time{}
		}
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
