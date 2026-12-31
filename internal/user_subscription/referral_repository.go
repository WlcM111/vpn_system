package user_subscription

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/nudges"
	"vpn-platform/internal/referrals"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Репозиторий реферальной программы.
//
// Доступные месяцы вычисляются, а не хранятся:
//   available = floor(converted_count / usersPerMonth) - sum(months_granted)
// После выдачи granted растёт, available -> 0 (идемпотентность).
// ============================================================================

const referralCodeAlphabet = "abcdefghjkmnpqrstuvwxyz23456789" // без 0/o/1/l/i
const referralCodeLength = 8

// EnsureReferralCode возвращает стабильный код пользователя, создавая при первом
// обращении. Гонка на создании разрешается через ON CONFLICT.
func (r *Repository) EnsureReferralCode(ctx context.Context, telegramID int64) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var code string
	err := r.pool.QueryRow(queryCtx,
		`SELECT code FROM referral_codes WHERE telegram_id = $1`, telegramID).Scan(&code)
	if err == nil {
		return code, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("select referral code: %w", err)
	}

	for attempt := 0; attempt < 5; attempt++ {
		candidate, genErr := generateReferralCode()
		if genErr != nil {
			return "", genErr
		}
		var stored string
		insErr := r.pool.QueryRow(queryCtx, `
			INSERT INTO referral_codes (telegram_id, code)
			VALUES ($1, $2)
			ON CONFLICT (telegram_id) DO UPDATE SET code = referral_codes.code
			RETURNING code
		`, telegramID, candidate).Scan(&stored)
		if insErr == nil {
			return stored, nil
		}
	}
	return "", errors.New("failed to allocate unique referral code")
}

// AttributeReferral фиксирует переход приглашённого по коду реферера (pending).
// Анти-фрод: код должен быть валиден; referrer != referee; привязка «прилипает».
// Возвращает (referrerTelegramID, attributed, error).
func (r *Repository) AttributeReferral(ctx context.Context, refereeTelegramID int64, referrerCode string) (int64, bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	tx, err := r.pool.Begin(queryCtx)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback(queryCtx) }()

	var referrerID int64
	err = tx.QueryRow(queryCtx,
		`SELECT telegram_id FROM referral_codes WHERE code = $1`, referrerCode).Scan(&referrerID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil // невалидный код — молча игнорируем
	}
	if err != nil {
		return 0, false, fmt.Errorf("lookup referrer by code: %w", err)
	}
	// Обе стороны — действующие аккаунты: код мог принадлежать записи, которую
	// владелец позже связал с аккаунтом сайта.
	if referrerID, err = accounts.EnsureTx(queryCtx, tx, referrerID); err != nil {
		return 0, false, err
	}
	refereeID, err := accounts.EnsureTx(queryCtx, tx, refereeTelegramID)
	if err != nil {
		return 0, false, err
	}
	if referrerID == refereeID {
		return 0, false, nil // самоприглашение
	}

	// Приглашают новых: тот, кто уже платил, пришёл сам. И двое не приглашают
	// друг друга — иначе каждая пара получала бы по месяцу ни за что.
	tag, err := tx.Exec(queryCtx, `
		INSERT INTO referrals (referee_telegram_id, referrer_telegram_id, status)
		SELECT $1, $2, 'pending'
		WHERE NOT EXISTS (SELECT 1 FROM subscription_grants WHERE telegram_id = $1 AND source = 'paid')
		  AND NOT EXISTS (SELECT 1 FROM referrals WHERE referee_telegram_id = $2 AND referrer_telegram_id = $1)
		ON CONFLICT (referee_telegram_id) DO NOTHING
	`, refereeID, referrerID)
	if err != nil {
		return 0, false, fmt.Errorf("insert referral: %w", err)
	}
	return referrerID, tag.RowsAffected() > 0, tx.Commit(queryCtx)
}

// MarkReferralConvertedTx засчитывает приглашённого в транзакции его оплаты —
// только первой: награда обещана за нового платного друга. Прежние оплаты видны
// по журналу начислений и по заказам (журнал появился позже первых оплат).
// Вызывается после ActivatePaidTx: начисление этой оплаты в журнале уже есть.
func (r *Repository) MarkReferralConvertedTx(ctx context.Context, tx pgx.Tx, refereeTelegramID int64, paymentID string) (int64, bool, error) {
	var referrerID int64
	err := tx.QueryRow(ctx, `
		UPDATE referrals
		SET status = 'converted', converted_at = now()
		WHERE referee_telegram_id = $1 AND status = 'pending'
		  AND NOT EXISTS (
			SELECT 1 FROM subscription_grants
			WHERE telegram_id = $1 AND source = 'paid' AND business_key <> $2)
		  AND NOT EXISTS (
			SELECT 1 FROM payments
			WHERE telegram_id IN (SELECT account_id FROM accounts WHERE account_id = $1 OR merged_into = $1)
			  AND status = 'succeeded' AND checkout_type = 'subscription_purchase' AND payment_id <> $2)
		RETURNING referrer_telegram_id
	`, refereeTelegramID, paymentID).Scan(&referrerID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("mark referral converted: %w", err)
	}
	return referrerID, true, nil
}

// CountConvertedReferrals возвращает число приглашённых с платной подпиской.
func (r *Repository) CountConvertedReferrals(ctx context.Context, referrerID int64) (int, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var n int
	err := r.pool.QueryRow(queryCtx, `
		SELECT COUNT(*) FROM referrals
		WHERE referrer_telegram_id = $1 AND status = 'converted'
	`, referrerID).Scan(&n)
	return n, err
}

// SumGrantedMonths возвращает сумму уже начисленных бесплатных месяцев.
func (r *Repository) SumGrantedMonths(ctx context.Context, referrerID int64) (int, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var n int
	err := r.pool.QueryRow(queryCtx, `
		SELECT COALESCE(SUM(months_granted), 0) FROM referral_reward_grants
		WHERE referrer_telegram_id = $1
	`, referrerID).Scan(&n)
	return n, err
}

// RedeemReferralMonthsTx начисляет доступные месяцы: продлевает подписку и пишет
// reward_grant в одной транзакции, под advisory-lock (защита от двойного нажатия).
// Возвращает (grantedMonths, newExpiresAt). grantedMonths=0 — нечего начислять.
func (r *Repository) RedeemReferralMonthsTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string, usersPerMonth, daysPerMonth int) (int, *time.Time, error) {
	if usersPerMonth <= 0 {
		usersPerMonth = 1
	}
	if daysPerMonth <= 0 {
		daysPerMonth = 30
	}

	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return 0, nil, err
	}

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, referralRedeemLockKey(telegramID)); err != nil {
		return 0, nil, fmt.Errorf("advisory lock: %w", err)
	}

	converted, err := referrals.CountedTx(ctx, tx, telegramID)
	if err != nil {
		return 0, nil, err
	}

	var granted int
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(SUM(months_granted), 0) FROM referral_reward_grants
		WHERE referrer_telegram_id = $1
	`, telegramID).Scan(&granted); err != nil {
		return 0, nil, fmt.Errorf("sum granted: %w", err)
	}

	available := converted/usersPerMonth - granted
	if available <= 0 {
		return 0, nil, nil
	}

	if err := r.closeLapsedPeriodTx(ctx, tx, telegramID); err != nil {
		return 0, nil, err
	}

	// Месяц за друга закрывает и льготный период: раньше статус оставался
	// grace, и по его окончании вместе с ним сгорали начисленные дни.
	addDays := available * daysPerMonth
	var newExpiresAt time.Time
	if err := tx.QueryRow(ctx, `
		UPDATE user_subscriptions
		SET expires_at = GREATEST(COALESCE(expires_at, now()), now()) + make_interval(days => $2),
			status = CASE WHEN status IN ('expired', 'none', 'grace') THEN 'active' ELSE status END,
			grace_until = NULL,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
		RETURNING expires_at
	`, telegramID, addDays).Scan(&newExpiresAt); err != nil {
		return 0, nil, fmt.Errorf("extend subscription: %w", err)
	}
	if _, err := r.ensureTokenTx(ctx, tx, telegramID, &newExpiresAt); err != nil {
		return 0, nil, err
	}

	// Награда видна и в общем журнале начислений: там же, где пробный период,
	// оплаты и бонусы.
	if _, err := tx.Exec(ctx, `
		WITH reward AS (
			INSERT INTO referral_reward_grants (referrer_telegram_id, months_granted)
			VALUES ($1, $2) RETURNING id
		)
		INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until)
		SELECT $1, 'referral', 'referral:' || id, $3::int, $4::timestamptz - make_interval(days => $3::int), $4 FROM reward
	`, telegramID, available, addDays, newExpiresAt); err != nil {
		return 0, nil, fmt.Errorf("insert reward grant: %w", err)
	}
	if err := nudges.ScheduleFirstAccessTx(ctx, tx, telegramID, "referral", time.Now().UTC()); err != nil {
		return 0, nil, err
	}

	return available, &newExpiresAt, nil
}

func generateReferralCode() (string, error) {
	b := make([]byte, referralCodeLength)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(referralCodeAlphabet))))
		if err != nil {
			return "", err
		}
		b[i] = referralCodeAlphabet[n.Int64()]
	}
	return string(b), nil
}

// referralRedeemLockKey — детерминированный ключ advisory-lock для сериализации
// начислений одного пользователя.
func referralRedeemLockKey(telegramID int64) int64 {
	return 0x5245460000000000 | (telegramID & 0x00000000FFFFFFFF)
}
