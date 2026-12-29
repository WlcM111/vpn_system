// Package referrals — состояние реферальной программы для бота и сайта.
// Начисляет дни только user-subscription-service (под своей блокировкой);
// здесь — чтение и личный код.
package referrals

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Stats — что показать участнику.
type Stats struct {
	Code            string
	InvitedTotal    int
	AvailableMonths int
	UsersPerMonth   int
}

const (
	codeAlphabet = "abcdefghjkmnpqrstuvwxyz23456789"
	codeLength   = 8
)

// Load читает статистику участника. Формула доступных месяцев повторяет
// user-subscription; решает при начислении он.
func Load(ctx context.Context, pool *pgxpool.Pool, accountID int64, usersPerMonth int) (*Stats, error) {
	usersPerMonth = max(usersPerMonth, 1)
	code, err := ensureCode(ctx, pool, accountID)
	if err != nil {
		return nil, err
	}
	var converted, granted int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT COUNT(*) FROM referrals WHERE referrer_telegram_id = $1 AND status = 'converted'),
		       (SELECT COALESCE(SUM(months_granted), 0) FROM referral_reward_grants WHERE referrer_telegram_id = $1)
	`, accountID).Scan(&converted, &granted); err != nil {
		return nil, fmt.Errorf("load referral stats: %w", err)
	}
	return &Stats{
		Code:            code,
		InvitedTotal:    converted,
		AvailableMonths: max(converted/usersPerMonth-granted, 0),
		UsersPerMonth:   usersPerMonth,
	}, nil
}

// ValidCode сообщает, может ли строка быть личным кодом.
func ValidCode(s string) bool {
	if len(s) != codeLength {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > 'z' || (s[i] > '9' && s[i] < 'a') {
			return false
		}
	}
	return true
}

// ensureCode возвращает код участника, создавая его при первом обращении. Тот
// же ON CONFLICT (telegram_id), что и в user-subscription: какой код вставится
// первым, тот и останется — все увидят один и тот же.
func ensureCode(ctx context.Context, pool *pgxpool.Pool, accountID int64) (string, error) {
	var code string
	err := pool.QueryRow(ctx, `SELECT code FROM referral_codes WHERE telegram_id = $1`, accountID).Scan(&code)
	if err == nil {
		return code, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("load referral code: %w", err)
	}
	for range 5 {
		candidate, err := newCode()
		if err != nil {
			return "", err
		}
		// Ошибка здесь — совпадение кода с чужим: пробуем другой.
		if err := pool.QueryRow(ctx, `
			INSERT INTO referral_codes (telegram_id, code) VALUES ($1, $2)
			ON CONFLICT (telegram_id) DO UPDATE SET code = referral_codes.code
			RETURNING code
		`, accountID, candidate).Scan(&code); err == nil {
			return code, nil
		}
	}
	return "", fmt.Errorf("failed to ensure referral code for %d", accountID)
}

func newCode() (string, error) {
	b := make([]byte, codeLength)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(codeAlphabet))))
		if err != nil {
			return "", err
		}
		b[i] = codeAlphabet[n.Int64()]
	}
	return string(b), nil
}
