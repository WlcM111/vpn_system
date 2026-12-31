package accounts

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ============================================================================
// Связывание Telegram и почты в один аккаунт.
//
// Человек подтвердил оба признака: вошёл в аккаунт сессии и ввёл код, который
// получил только владелец второго признака. Дальше возможны случаи:
//
//   • второй признак свободен                     → записывается в аккаунт;
//   • он уже у этого же аккаунта                   → ничего не меняется;
//   • он у другого аккаунта, и один из двух пуст   → пустой поглощается, права
//     и история остаются у непустого;
//   • оба аккаунта с правами                       → права складывает Merger
//     (internal/merge): платная подписка может действовать только у одного;
//   • сложить нельзя                               → конфликт: обе записи без
//     изменений, случай попадает в account_link_conflicts.
//
// «Пустой» — без триала, начислений, оплат, сохранённой карты и реферальных
// наград. Терять в нём нечего, поэтому решение однозначно.
// ============================================================================

// Identity — вид признака.
type Identity string

const (
	IdentityTelegram Identity = "telegram"
	IdentityEmail    Identity = "email"
)

// Outcome — итог связывания.
type Outcome string

const (
	// OutcomeLinked — признак был свободен.
	OutcomeLinked Outcome = "linked"
	// OutcomeAlready — признак уже принадлежал этому аккаунту.
	OutcomeAlready Outcome = "already"
	// OutcomeMerged — два аккаунта стали одним.
	OutcomeMerged Outcome = "merged"
	// OutcomeConflict — объединить нельзя, ничего не изменено. Почему — Reason.
	OutcomeConflict Outcome = "conflict"
	// OutcomeOccupied — у аккаунта уже есть другой признак этого вида.
	OutcomeOccupied Outcome = "occupied"
)

// LinkResult — итог и аккаунт, которым пользователь продолжает пользоваться.
// ConflictID — номер записи account_link_conflicts: по нему поддержка находит
// обе записи.
type LinkResult struct {
	Outcome    Outcome
	AccountID  int64
	ConflictID int64
	// Reason — причина конфликта: ReasonOtherLogin или Merged.Refusal.
	Reason string
	// Merge — как сложились права. nil — складывать было нечего.
	Merge *Merged
}

// ReasonOtherLogin — у второго аккаунта уже есть и почта, и Telegram: это
// полноценный аккаунт, и объединение отняло бы у него один из входов.
const ReasonOtherLogin = "other_login"

// Merged — итог сложения прав двух аккаунтов.
type Merged struct {
	// To — оставшийся аккаунт, From — поглощённый.
	To, From int64
	// Refusal — почему сложить нельзя; пусто — сложены.
	Refusal string
	// Until — до какого дня действует подписка; nil — не действует.
	Until *time.Time
	// Added — сколько прибавилось к сроку, TrialDropped — сколько пробного
	// времени второго аккаунта не прибавилось.
	Added, TrialDropped time.Duration
	// Devices — перешло устройств, Displaced — кому не хватило места.
	Devices   int
	Displaced []string
	// Refresh — на части устройств подписку нужно обновить вручную.
	Refresh bool
}

// AddedDays — прибавленный срок в днях для человека. От начала суток до
// объединения всегда проходит сколько-то времени, поэтому остаток округляется:
// неделя, начатая минуту назад, — это семь дней, а не шесть.
func (m *Merged) AddedDays() int { return int(m.Added.Round(24*time.Hour) / (24 * time.Hour)) }

// Merger складывает права двух аккаунтов в открытой транзакции. Отказ — это
// Refusal, а не ошибка: тогда он ничего не меняет.
type Merger func(ctx context.Context, tx pgx.Tx, current, other *Account) (*Merged, error)

// errRetryLink — состав участников изменился, пока шла блокировка.
var errRetryLink = errors.New("link participants changed")

// Beginner начинает транзакцию: пул — самостоятельную, открытая транзакция —
// вложенную (точку сохранения). Второе нужно, чтобы одноразовый код погасился
// вместе с привязкой или не погасился вовсе.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// LinkTelegram привязывает подтверждённый Telegram к аккаунту.
func LinkTelegram(ctx context.Context, db Beginner, accountID int64, p Profile, merge Merger) (LinkResult, error) {
	if !IsTelegramID(p.TelegramID) {
		return LinkResult{}, fmt.Errorf("invalid telegram id %d", p.TelegramID)
	}
	return link(ctx, db, accountID, linkRequest{kind: IdentityTelegram, profile: p, merge: merge})
}

// LinkEmail привязывает подтверждённую почту к аккаунту.
func LinkEmail(ctx context.Context, db Beginner, accountID int64, e Email, merge Merger) (LinkResult, error) {
	return link(ctx, db, accountID, linkRequest{kind: IdentityEmail, email: e, merge: merge})
}

type linkRequest struct {
	kind    Identity
	profile Profile
	email   Email
	merge   Merger
}

func link(ctx context.Context, db Beginner, accountID int64, req linkRequest) (LinkResult, error) {
	var lastErr error
	for range 5 {
		res, err := linkOnce(ctx, db, accountID, req)
		if err == nil {
			return res, nil
		}
		lastErr = err
		// Гонка двух привязок: вторая увидит результат первой и решит заново.
		var pgErr *pgconn.PgError
		if errors.Is(err, errRetryLink) || (errors.As(err, &pgErr) && (pgErr.Code == "23505" || pgErr.Code == "40P01")) {
			continue
		}
		return LinkResult{}, err
	}
	return LinkResult{}, fmt.Errorf("link %s: %w", req.kind, lastErr)
}

func linkOnce(ctx context.Context, db Beginner, accountID int64, req linkRequest) (LinkResult, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return LinkResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	ownerID, err := identityOwner(ctx, tx, req)
	if err != nil {
		return LinkResult{}, err
	}
	locked, err := lockAccounts(ctx, tx, accountID, ownerID)
	if err != nil {
		return LinkResult{}, err
	}
	cur := locked[accountID]
	if cur == nil {
		return LinkResult{}, ErrNotFound
	}
	if cur.MergedInto != 0 {
		return LinkResult{}, fmt.Errorf("account %d is already merged", accountID)
	}
	// Владелец мог смениться между чтением и блокировкой.
	if again, err := identityOwner(ctx, tx, req); err != nil {
		return LinkResult{}, err
	} else if again != ownerID {
		return LinkResult{}, errRetryLink
	}

	if ownerID == accountID {
		if err := saveProfileIfTelegram(ctx, tx, req); err != nil {
			return LinkResult{}, err
		}
		return LinkResult{Outcome: OutcomeAlready, AccountID: accountID}, tx.Commit(ctx)
	}
	if (req.kind == IdentityTelegram && cur.HasTelegram()) || (req.kind == IdentityEmail && cur.HasEmail()) {
		return LinkResult{Outcome: OutcomeOccupied, AccountID: accountID}, nil
	}

	if ownerID == 0 {
		if err := attach(ctx, tx, accountID, req); err != nil {
			return LinkResult{}, err
		}
		if err := saveProfileIfTelegram(ctx, tx, req); err != nil {
			return LinkResult{}, err
		}
		return LinkResult{Outcome: OutcomeLinked, AccountID: accountID}, tx.Commit(ctx)
	}

	owner := locked[ownerID]
	// Владелец, у которого есть и второй способ входа, — полноценный аккаунт:
	// поглощение отняло бы у него этот вход.
	if owner.HasTelegram() && owner.HasEmail() {
		return conflict(ctx, tx, accountID, ownerID, req.kind, ReasonOtherLogin)
	}
	ownerRights, err := hasRights(ctx, tx, ownerID)
	if err != nil {
		return LinkResult{}, err
	}
	curRights, err := hasRights(ctx, tx, accountID)
	if err != nil {
		return LinkResult{}, err
	}

	res := LinkResult{Outcome: OutcomeMerged, AccountID: accountID}
	switch {
	case !ownerRights:
	case !curRights:
		res.AccountID = ownerID
	default:
		if res.Merge, err = req.merge(ctx, tx, cur, owner); err != nil {
			return LinkResult{}, err
		}
		if res.Merge.Refusal != "" {
			return conflict(ctx, tx, accountID, ownerID, req.kind, res.Merge.Refusal)
		}
		res.AccountID = res.Merge.To
	}

	// Вход поглощённого переходит к оставшемуся.
	to, from, moved := cur, owner, req
	if res.AccountID == ownerID {
		to, from = owner, cur
		moved = linkRequest{kind: IdentityEmail, email: Email{Address: cur.Email, Key: cur.EmailKey}}
		if req.kind == IdentityEmail {
			moved = linkRequest{kind: IdentityTelegram, profile: Profile{TelegramID: cur.TelegramID}}
		}
	}
	if err := absorb(ctx, tx, from, to); err != nil {
		return LinkResult{}, err
	}
	if err := attach(ctx, tx, to.ID, moved); err != nil {
		return LinkResult{}, err
	}
	if err := saveProfileIfTelegram(ctx, tx, req); err != nil {
		return LinkResult{}, err
	}
	return res, tx.Commit(ctx)
}

// conflict записывает неудавшееся объединение: по номеру записи поддержка
// находит оба аккаунта.
func conflict(ctx context.Context, tx pgx.Tx, accountID, otherID int64, kind Identity, reason string) (LinkResult, error) {
	res := LinkResult{Outcome: OutcomeConflict, AccountID: accountID, Reason: reason}
	if err := tx.QueryRow(ctx, `
		INSERT INTO account_link_conflicts (account_id, other_account_id, identity, reason)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (account_id, other_account_id, identity) DO UPDATE
		SET attempts = account_link_conflicts.attempts + 1, last_attempt_at = now(), reason = EXCLUDED.reason
		RETURNING id
	`, accountID, otherID, string(kind), reason).Scan(&res.ConflictID); err != nil {
		return LinkResult{}, fmt.Errorf("record link conflict: %w", err)
	}
	return res, tx.Commit(ctx)
}

func identityOwner(ctx context.Context, tx pgx.Tx, req linkRequest) (int64, error) {
	var id int64
	var err error
	if req.kind == IdentityTelegram {
		err = tx.QueryRow(ctx, `SELECT account_id FROM accounts WHERE telegram_id = $1`, req.profile.TelegramID).Scan(&id)
	} else {
		err = tx.QueryRow(ctx, `SELECT account_id FROM accounts WHERE email_key = $1`, req.email.Key).Scan(&id)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("find identity owner: %w", err)
	}
	return id, nil
}

// lockAccounts блокирует аккаунты в порядке номеров: встречные привязки не
// образуют взаимной блокировки.
func lockAccounts(ctx context.Context, tx pgx.Tx, ids ...int64) (map[int64]*Account, error) {
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make(map[int64]*Account, len(ids))
	for _, id := range ids {
		if id == 0 || out[id] != nil {
			continue
		}
		a, err := scanAccount(tx.QueryRow(ctx, `SELECT `+accountColumns+` FROM accounts WHERE account_id = $1 FOR UPDATE`, id))
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = a
	}
	return out, nil
}

func attach(ctx context.Context, tx pgx.Tx, accountID int64, req linkRequest) error {
	var err error
	if req.kind == IdentityTelegram {
		_, err = tx.Exec(ctx, `
			UPDATE accounts
			SET telegram_id = $2, telegram_verified_at = now(), bot_blocked_at = NULL, updated_at = now()
			WHERE account_id = $1
		`, accountID, req.profile.TelegramID)
	} else {
		_, err = tx.Exec(ctx, `
			UPDATE accounts
			SET email = $2, email_key = $3, email_verified_at = now(), updated_at = now()
			WHERE account_id = $1
		`, accountID, req.email.Address, req.email.Key)
	}
	if err != nil {
		return fmt.Errorf("attach %s: %w", req.kind, err)
	}
	return claimUsedTrialTx(ctx, tx, accountID)
}

// claimUsedTrialTx закрепляет новый признак за уже использованным пробным
// периодом. Без этого псевдоним привязанной почты дал бы второй триал.
func claimUsedTrialTx(ctx context.Context, tx pgx.Tx, accountID int64) error {
	acc, err := GetTx(ctx, tx, accountID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trial_claims (claim_key, account_id)
		SELECT unnest($1::text[]), $2::bigint
		WHERE EXISTS (SELECT 1 FROM user_subscriptions WHERE telegram_id = $2::bigint AND trial_used)
		ON CONFLICT (claim_key) DO NOTHING
	`, acc.TrialClaims(), accountID); err != nil {
		return fmt.Errorf("claim used trial: %w", err)
	}
	return nil
}

func saveProfileIfTelegram(ctx context.Context, tx pgx.Tx, req linkRequest) error {
	if req.kind != IdentityTelegram {
		return nil
	}
	return SaveProfileTx(ctx, tx, req.profile)
}

// hasRights сообщает, есть ли у аккаунта что терять. Незавершённые и
// отменённые заказы правом не считаются: история и поздняя оплата по ним
// находят владельца через merged_into.
func hasRights(ctx context.Context, tx pgx.Tx, accountID int64) (bool, error) {
	var has bool
	err := tx.QueryRow(ctx, `
		SELECT
			EXISTS (SELECT 1 FROM user_subscriptions
			        WHERE telegram_id = $1 AND (trial_used OR status <> 'none' OR expires_at IS NOT NULL))
			OR EXISTS (SELECT 1 FROM subscription_grants WHERE telegram_id = $1)
			OR EXISTS (SELECT 1 FROM payments
			           WHERE telegram_id = $1
			             AND (paid_at IS NOT NULL
			                  OR status IN ('succeeded', 'review_required', 'disputed', 'chargebacked', 'partially_refunded')))
			OR EXISTS (SELECT 1 FROM crypto_invoices WHERE telegram_id = $1 AND paid_at IS NOT NULL)
			OR EXISTS (SELECT 1 FROM billing_customers WHERE telegram_id = $1)
			OR EXISTS (SELECT 1 FROM billing_recurring_profiles WHERE telegram_id = $1)
			OR EXISTS (SELECT 1 FROM referrals WHERE referrer_telegram_id = $1 AND status = 'converted')
			OR EXISTS (SELECT 1 FROM referral_reward_grants WHERE referrer_telegram_id = $1)
	`, accountID).Scan(&has)
	if err != nil {
		return false, fmt.Errorf("check account rights: %w", err)
	}
	return has, nil
}

// absorb закрывает аккаунт from в пользу to. Права к этому моменту уже у to.
// Приглашения переходят к to: иначе друг, пришедший по ссылке, перестал бы
// засчитываться.
func absorb(ctx context.Context, tx pgx.Tx, from, to *Account) error {
	steps := []string{
		// Кто пригласил поглощаемого — если у нового владельца ещё нет
		// пригласившего и это не он сам.
		`UPDATE referrals SET referee_telegram_id = $2
		 WHERE referee_telegram_id = $1 AND referrer_telegram_id <> $2
		   AND NOT EXISTS (SELECT 1 FROM referrals WHERE referee_telegram_id = $2)`,
		// Кого пригласил поглощаемый.
		`UPDATE referrals SET referrer_telegram_id = $2
		 WHERE referrer_telegram_id = $1 AND referee_telegram_id <> $2`,
		// Личный код: разосланная ссылка продолжает работать. Если код есть у
		// обоих, старый находит владельца через merged_into.
		`UPDATE referral_codes SET telegram_id = $2
		 WHERE telegram_id = $1 AND NOT EXISTS (SELECT 1 FROM referral_codes WHERE telegram_id = $2)`,
		// Браузеры, с которых заходили: по ним видно приглашение самого себя.
		`INSERT INTO web_devices (device_hash, account_id, created_at)
		 SELECT device_hash, $2::bigint, created_at FROM web_devices WHERE account_id = $1::bigint
		 ON CONFLICT DO NOTHING`,
		// Кто отказался от подсказок хотя бы в одном аккаунте, тот отказался.
		`UPDATE accounts SET tips_enabled = tips_enabled AND (SELECT tips_enabled FROM accounts WHERE account_id = $1)
		 WHERE account_id = $2`,
		`UPDATE account_link_conflicts SET resolved_at = now()
		 WHERE resolved_at IS NULL AND ((account_id = $1 AND other_account_id = $2) OR (account_id = $2 AND other_account_id = $1))`,
		`UPDATE accounts
		 SET telegram_id = NULL, telegram_verified_at = NULL,
		     email = NULL, email_key = NULL, email_verified_at = NULL,
		     merged_into = $2, updated_at = now()
		 WHERE account_id = $1`,
	}
	for _, q := range steps {
		if _, err := tx.Exec(ctx, q, from.ID, to.ID); err != nil {
			return fmt.Errorf("absorb account: %w", err)
		}
	}
	return nil
}
