// Package accounts — единый аккаунт House VPN для бота и сайта.
//
// Номер аккаунта (account_id) — это значение, которое во всех остальных
// таблицах и командах называется telegram_id. У пользователей бота он равен их
// Telegram ID, у зарегистрированных по почте берётся из диапазона, где Telegram
// ID быть не может (см. миграцию user-subscription-service/0011_accounts.sql).
// Поэтому сравнивать номер аккаунта с Telegram ID или слать по нему сообщения
// нельзя: для этого есть ResolveTelegram и ChatID.
package accounts

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// telegramIDLimit — Telegram ID занимает не больше 52 бит
// (https://core.telegram.org/bots/api#user).
const telegramIDLimit int64 = 1 << 52

// IsTelegramID сообщает, может ли число быть Telegram ID пользователя.
func IsTelegramID(id int64) bool { return id > 0 && id < telegramIDLimit }

// IsWebID — номер аккаунта, созданного на сайте по почте.
func IsWebID(accountID int64) bool { return accountID > telegramIDLimit }

// Account — запись аккаунта. TelegramID == 0 — Telegram не привязан,
// пустой EmailKey — нет почты.
type Account struct {
	ID          int64
	TelegramID  int64
	Email       string
	EmailKey    string
	MergedInto  int64
	TipsEnabled bool
	CreatedAt   time.Time
}

// HasTelegram и HasEmail — подтверждённые способы входа.
func (a *Account) HasTelegram() bool { return a.TelegramID != 0 }
func (a *Account) HasEmail() bool    { return a.EmailKey != "" }

// EmailDomain — домен почты аккаунта; пусто, если её нет.
func (a *Account) EmailDomain() string {
	if !a.HasEmail() {
		return ""
	}
	return Email{Address: a.Email, Key: a.EmailKey}.Domain()
}

// Profile — данные отправителя из подлинного события Telegram.
type Profile struct {
	TelegramID int64
	Username   string
	FirstName  string
	LastName   string
}

// ErrNotFound — аккаунта нет.
var ErrNotFound = errors.New("account not found")

// querier — общий интерфейс пула и транзакции.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Repository читает и меняет аккаунты.
type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository { return &Repository{pool: pool} }

const accountColumns = `account_id, COALESCE(telegram_id, 0), COALESCE(email, ''), COALESCE(email_key, ''),
	COALESCE(merged_into, 0), tips_enabled, created_at`

func scanAccount(row pgx.Row) (*Account, error) {
	var a Account
	err := row.Scan(&a.ID, &a.TelegramID, &a.Email, &a.EmailKey, &a.MergedInto, &a.TipsEnabled, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan account: %w", err)
	}
	return &a, nil
}

// ResolveTelegram возвращает номер аккаунта, которому принадлежит Telegram ID.
// Если записи ещё нет, это будущий аккаунт бота, и его номер совпадёт с ID.
// Ошибку базы нельзя заменять догадкой: Telegram может быть привязан к
// аккаунту с сайта, и команда ушла бы в чужую (новую) запись.
func (r *Repository) ResolveTelegram(ctx context.Context, telegramID int64) (int64, error) {
	var id int64
	err := r.pool.QueryRow(ctx, `SELECT account_id FROM accounts WHERE telegram_id = $1`, telegramID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return telegramID, nil
	}
	if err != nil {
		return 0, fmt.Errorf("resolve telegram account: %w", err)
	}
	return id, nil
}

// ChatID — куда отправить сообщение аккаунту. ok=false: Telegram не привязан,
// отправлять некуда. У аккаунтов бота номер и есть чат, запрос к базе не нужен:
// доставка их сообщений от новой таблицы не зависит.
func (r *Repository) ChatID(ctx context.Context, accountID int64) (chatID int64, ok bool, err error) {
	if IsTelegramID(accountID) {
		return accountID, true, nil
	}
	err = r.pool.QueryRow(ctx,
		`SELECT COALESCE(telegram_id, 0) FROM accounts WHERE account_id = $1`, accountID).Scan(&chatID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("load account chat: %w", err)
	}
	return chatID, chatID != 0, nil
}

// Get читает аккаунт.
func (r *Repository) Get(ctx context.Context, accountID int64) (*Account, error) {
	return scanAccount(r.pool.QueryRow(ctx, `SELECT `+accountColumns+` FROM accounts WHERE account_id = $1`, accountID))
}

// EffectiveTx возвращает аккаунт, которому принадлежат права, и удерживает его
// от связывания до конца транзакции. Поглощённый аккаунт заменяется тем, кто
// его поглотил: событие об оплате могло уйти до связывания.
//
// Блокировка FOR SHARE обязательна для всех, кто выдаёт права: связывание
// берёт FOR UPDATE и потому не увидит «пустой» аккаунт, которому прямо сейчас
// начисляется доступ.
func EffectiveTx(ctx context.Context, tx pgx.Tx, accountID int64) (int64, error) {
	id := accountID
	for range 4 {
		var merged int64
		err := tx.QueryRow(ctx,
			`SELECT COALESCE(merged_into, 0) FROM accounts WHERE account_id = $1 FOR SHARE`, id).Scan(&merged)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		if err != nil {
			return 0, fmt.Errorf("lock account: %w", err)
		}
		if merged == 0 {
			return id, nil
		}
		id = merged
	}
	return 0, fmt.Errorf("account %d: merge chain is too long", accountID)
}

// SaveProfileTx записывает имя из подлинного события Telegram. Аккаунт по
// имени никогда не ищется: имя меняется и переходит другим людям.
func SaveProfileTx(ctx context.Context, tx pgx.Tx, p Profile) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO telegram_users (telegram_id, username, first_name, last_name, last_seen_at)
		VALUES ($1, NULLIF($2, ''), NULLIF($3, ''), NULLIF($4, ''), now())
		ON CONFLICT (telegram_id) DO UPDATE SET
			username     = EXCLUDED.username,
			first_name   = EXCLUDED.first_name,
			last_name    = EXCLUDED.last_name,
			last_seen_at = now(),
			updated_at   = now()
	`, p.TelegramID, p.Username, p.FirstName, p.LastName)
	if err != nil {
		return fmt.Errorf("save telegram profile: %w", err)
	}
	return nil
}

// UncheckedTelegram — пользователи бота, чьё имя не подтверждалось дольше age:
// они не писали боту и с Telegram их не сверяли. Сначала те, кого не сверяли
// ни разу, и те, кто заходил недавно.
func (r *Repository) UncheckedTelegram(ctx context.Context, age time.Duration, limit int) ([]int64, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT telegram_id FROM telegram_users
		WHERE COALESCE(last_seen_at, '-infinity') < now() - $1::interval
		  AND COALESCE(name_checked_at, '-infinity') < now() - $1::interval
		ORDER BY name_checked_at NULLS FIRST, last_seen_at DESC NULLS LAST, telegram_id
		LIMIT $2
	`, age, limit)
	if err != nil {
		return nil, fmt.Errorf("load unchecked telegram names: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("load unchecked telegram names: %w", err)
	}
	return ids, nil
}

// SaveTelegramName записывает имя, которое сообщил сам Telegram (getChat).
// Пустое — имени у человека больше нет. Визитом это не считается.
func (r *Repository) SaveTelegramName(ctx context.Context, telegramID int64, username string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE telegram_users
		SET username = NULLIF($2, ''), name_checked_at = now(),
		    updated_at = CASE WHEN username IS DISTINCT FROM NULLIF($2, '') THEN now() ELSE updated_at END
		WHERE telegram_id = $1
	`, telegramID, username)
	if err != nil {
		return fmt.Errorf("save telegram name: %w", err)
	}
	return nil
}

// MarkTelegramChecked — спросить имя не удалось, до следующего раза не повторять.
func (r *Repository) MarkTelegramChecked(ctx context.Context, telegramID int64) error {
	_, err := r.pool.Exec(ctx, `UPDATE telegram_users SET name_checked_at = now() WHERE telegram_id = $1`, telegramID)
	if err != nil {
		return fmt.Errorf("mark telegram name checked: %w", err)
	}
	return nil
}

// LoginTelegramTx возвращает аккаунт подтверждённого владельца Telegram ID, а
// при первом входе создаёт его — точно такой же, какой создал бы бот.
func LoginTelegramTx(ctx context.Context, tx pgx.Tx, p Profile) (acc *Account, created bool, err error) {
	if !IsTelegramID(p.TelegramID) {
		return nil, false, fmt.Errorf("invalid telegram id %d", p.TelegramID)
	}
	find := func() (*Account, error) {
		return scanAccount(tx.QueryRow(ctx, `SELECT `+accountColumns+` FROM accounts WHERE telegram_id = $1`, p.TelegramID))
	}
	acc, err = find()
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, false, err
	}
	created = errors.Is(err, ErrNotFound)
	// Аккаунт нового пользователя создаёт триггер telegram_users.
	if err := SaveProfileTx(ctx, tx, p); err != nil {
		return nil, false, err
	}
	if created {
		if acc, err = find(); err != nil {
			return nil, false, err
		}
	}
	return acc, created, nil
}

// LoginEmailTx возвращает аккаунт с подтверждённой почтой, а при первом входе
// создаёт его. Почта уже подтверждена кодом.
func LoginEmailTx(ctx context.Context, tx pgx.Tx, e Email) (acc *Account, created bool, err error) {
	acc, err = scanAccount(tx.QueryRow(ctx, `
		INSERT INTO accounts (account_id, email, email_key, email_verified_at)
		VALUES (nextval('account_id_seq'), $1, $2, now())
		ON CONFLICT (email_key) DO NOTHING
		RETURNING `+accountColumns, e.Address, e.Key))
	if err == nil {
		return acc, true, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, false, err
	}
	acc, err = scanAccount(tx.QueryRow(ctx, `SELECT `+accountColumns+` FROM accounts WHERE email_key = $1`, e.Key))
	return acc, false, err
}

// SetTips включает и выключает подсказки бота.
func (r *Repository) SetTips(ctx context.Context, accountID int64, enabled bool) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE accounts SET tips_enabled = $2, updated_at = now() WHERE account_id = $1`, accountID, enabled)
	if err != nil {
		return fmt.Errorf("set tips: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SetBotBlocked запоминает, что бот заблокирован (или снова доступен).
func (r *Repository) SetBotBlocked(ctx context.Context, telegramID int64, blocked bool) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE accounts
		SET bot_blocked_at = CASE WHEN $2 THEN now() END, updated_at = now()
		WHERE telegram_id = $1 AND (bot_blocked_at IS NOT NULL) <> $2
	`, telegramID, blocked)
	if err != nil {
		return fmt.Errorf("set bot blocked: %w", err)
	}
	return nil
}

// EnsureTx возвращает действующий аккаунт для номера из команды и удерживает
// его от связывания до конца транзакции (см. EffectiveTx). Для пользователя
// бота, которого ещё нет в базе, создаёт запись. Если Telegram ID из команды
// уже привязан к аккаунту с сайта, возвращает этот аккаунт.
func EnsureTx(ctx context.Context, tx pgx.Tx, accountID int64) (int64, error) {
	id, err := EffectiveTx(ctx, tx, accountID)
	if !errors.Is(err, ErrNotFound) {
		return id, err
	}
	if !IsTelegramID(accountID) {
		return 0, fmt.Errorf("account %d: %w", accountID, ErrNotFound)
	}
	// Аккаунт создаёт триггер telegram_users.
	if _, err := tx.Exec(ctx, `
		INSERT INTO telegram_users (telegram_id) VALUES ($1)
		ON CONFLICT (telegram_id) DO NOTHING
	`, accountID); err != nil {
		return 0, fmt.Errorf("insert telegram user: %w", err)
	}
	var owner int64
	if err := tx.QueryRow(ctx,
		`SELECT account_id FROM accounts WHERE telegram_id = $1`, accountID).Scan(&owner); err != nil {
		return 0, fmt.Errorf("find account of telegram user: %w", err)
	}
	return EffectiveTx(ctx, tx, owner)
}

// TrialClaims — признаки, по которым пробный период выдаётся один раз.
func (a *Account) TrialClaims() []string {
	var out []string
	if a.HasTelegram() {
		out = append(out, fmt.Sprintf("tg:%d", a.TelegramID))
	}
	if a.HasEmail() {
		out = append(out, Email{Address: a.Email, Key: a.EmailKey}.MailboxClaim())
	}
	return out
}

// GetTx читает аккаунт в транзакции.
func GetTx(ctx context.Context, tx pgx.Tx, accountID int64) (*Account, error) {
	return scanAccount(tx.QueryRow(ctx, `SELECT `+accountColumns+` FROM accounts WHERE account_id = $1`, accountID))
}

// TrialClaimedByOther сообщает, получал ли пробный период другой аккаунт с
// теми же признаками (например, псевдоним той же почты).
func TrialClaimedByOther(ctx context.Context, q querier, a *Account) (bool, error) {
	var used bool
	err := q.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM trial_claims c
			JOIN accounts o ON o.account_id = c.account_id
			WHERE c.claim_key = ANY($1)
			  AND COALESCE(o.merged_into, o.account_id) <> $2
		)
	`, a.TrialClaims(), a.ID).Scan(&used)
	if err != nil {
		return false, fmt.Errorf("check trial claims: %w", err)
	}
	return used, nil
}
