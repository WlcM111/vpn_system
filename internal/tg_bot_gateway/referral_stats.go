package tg_bot_gateway

import (
	"context"
	"errors"
	"time"

	"vpn-platform/internal/referrals"
)

// loadReferralStats читает состояние реферальной программы напрямую из БД
// (у бота есть pgPool, как и для broadcast).
func (a *App) loadReferralStats(ctx context.Context, accountID int64) (*referrals.Stats, error) {
	if a.pgPool == nil {
		return nil, errors.New("referral: db is not configured")
	}
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return referrals.Load(queryCtx, a.pgPool, accountID, a.referralUsersPerMonth)
}
