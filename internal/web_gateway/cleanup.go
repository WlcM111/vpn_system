package web_gateway

import (
	"context"
	"log/slog"
	"time"
)

// RunCleanup раз в час удаляет то, что больше не нужно: завершённые запросы
// подтверждения (в них почта и имя), старые счётчики и закрытые сеансы.
func (a *App) RunCleanup(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		if err := a.cleanup(ctx); err != nil && ctx.Err() == nil {
			slog.Error("web: cleanup failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *App) cleanup(ctx context.Context) error {
	for _, q := range []string{
		`DELETE FROM web_auth_challenges WHERE created_at < now() - interval '2 days'`,
		`DELETE FROM web_rate_limits WHERE window_start < now() - interval '2 days'`,
		`DELETE FROM web_sessions WHERE COALESCE(revoked_at, expires_at) < now() - interval '30 days'
		    OR last_seen_at < now() - interval '60 days'`,
		`DELETE FROM web_commands WHERE created_at < now() - interval '180 days'`,
		`DELETE FROM source_visits WHERE day < current_date - 730`,
	} {
		if _, err := a.pool.Exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
