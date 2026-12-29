package web_gateway

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"strings"

	"vpn-platform/internal/accounts"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Пробный период на сайте.
//
// В боте повтор сдерживает сам Telegram: новый аккаунт там нужно завести на
// номер телефона. Почту можно завести за минуту, поэтому для аккаунта без
// Telegram действуют дополнительные правила (Соглашение, п. 3.2: в повторном
// пробном периоде отказывают одному пользователю и одному устройству):
//
//	устройство  на нём уже открывали аккаунт, который брал пробный период;
//	сеть        за сутки из неё начато слишком много пробных периодов;
//	почта       одноразовый ящик, который не нужно регистрировать.
//
// Это не отказ навсегда: достаточно привязать Telegram, и правила станут
// такими же, как в боте. Псевдонимы одной почты отсекает user-subscription
// (trial_claims).
// ============================================================================

//go:embed disposable_domains.txt
var disposableList string

var disposableDomains = func() map[string]bool {
	out := map[string]bool{}
	for line := range strings.Lines(disposableList) {
		if d := strings.TrimSpace(line); d != "" && !strings.HasPrefix(d, "#") {
			out[d] = true
		}
	}
	return out
}()

// isDisposable проверяет домен и его родителей: службы раздают поддомены.
func isDisposable(domain string) bool {
	for {
		if disposableDomains[domain] {
			return true
		}
		_, parent, ok := strings.Cut(domain, ".")
		if !ok || !strings.Contains(parent, ".") {
			return false
		}
		domain = parent
	}
}

var (
	errNoAccess  = &apiError{Status: 409, Code: "no_access", Message: "Сейчас доступа нет. Начните пробный период или выберите тариф."}
	errTrialUsed = &apiError{Status: 409, Code: "trial_used", Message: "Пробный период уже использован."}
	errTrialOn   = &apiError{Status: 409, Code: "access_active", Message: "Доступ уже действует."}
	// errTrialTelegram — не хватает подтверждения через Telegram.
	errTrialTelegram = &apiError{Status: 403, Code: "trial_needs_telegram"}
)

func needsTelegram(message string) *apiError {
	e := *errTrialTelegram
	e.Message = message
	return &e
}

func (a *App) allowTrial(ctx context.Context, r *request, acc *accounts.Account) error {
	if ok, err := a.limits.hit(ctx, limitTrial, accountKey(acc.ID)); err != nil {
		return err
	} else if !ok {
		return errTooMany
	}
	access, err := a.loadAccess(ctx, acc.ID)
	if err != nil {
		return err
	}
	switch {
	case access.active():
		return errTrialOn
	case !access.TrialAvailable:
		return errTrialUsed
	}
	claimed, err := accounts.TrialClaimedByOther(ctx, a.pool, acc)
	if err != nil {
		return err
	}
	if claimed {
		return errTrialUsed
	}
	if acc.HasTelegram() {
		return nil
	}

	if isDisposable(acc.EmailDomain()) {
		return needsTelegram("Для временных почтовых ящиков пробный период включается после привязки Telegram.")
	}
	used, err := a.trialUsedOnDevice(ctx, cookieToken(r.Request, cookieDevice), acc.ID)
	if err != nil {
		return err
	}
	if used {
		return needsTelegram("На этом устройстве пробный период уже начинали с другого аккаунта. Привяжите Telegram, чтобы продолжить,\u00a0— или выберите тариф.")
	}
	for _, l := range []struct {
		limit   limit
		subject string
	}{
		{limitTrialAddress, r.address()},
		{limit{"trial-network", a.cfg.TrialNetworkLimit, limitTrialAddress.window}, r.network()},
	} {
		ok, err := a.limits.hit(ctx, l.limit, l.subject)
		if err != nil {
			return err
		}
		if !ok {
			slog.Warn("web: trial limit reached", "limit", l.limit.name)
			return needsTelegram("Из вашей сети сегодня начато много пробных периодов. Привяжите Telegram, чтобы продолжить.")
		}
	}
	return nil
}

func (a *App) trialUsedOnDevice(ctx context.Context, device string, accountID int64) (bool, error) {
	if device == "" {
		return false, nil
	}
	var used bool
	err := a.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM web_devices d
			JOIN accounts a ON a.account_id = d.account_id
			JOIN user_subscriptions us ON us.telegram_id = COALESCE(a.merged_into, a.account_id)
			WHERE d.device_hash = $1 AND us.telegram_id <> $2 AND us.trial_used)
	`, a.cfg.Keys.Digest("device", device), accountID).Scan(&used)
	if err != nil {
		return false, fmt.Errorf("check device trial: %w", err)
	}
	return used, nil
}

func (a *App) rememberDeviceTx(ctx context.Context, tx pgx.Tx, device string, accountID int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO web_devices (device_hash, account_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
	`, a.cfg.Keys.Digest("device", device), accountID)
	if err != nil {
		return fmt.Errorf("remember device: %w", err)
	}
	return nil
}
