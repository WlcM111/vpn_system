package user_subscription

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/promo"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Бонус за покупку: дни действующей акции добавляются к только что оплаченному
// сроку. Условия — internal/promo.
//
// Начисление идёт в транзакции оплаты, до публикации событий: оркестратор,
// биллинг и пользователь узнают сразу об итоговом сроке. Повтор события об
// оплате сюда не доходит (ActivatePaidTx), а повторный бонус не даёт выдать
// UNIQUE (telegram_id, source, business_key) в subscription_grants.
// ============================================================================

// PurchaseBonus — начисленный бонус.
type PurchaseBonus struct {
	Title string
	Days  int
	State *SubscriptionState
}

// GrantPurchaseBonusTx вызывается сразу после ActivatePaidTx: строка подписки
// уже заблокирована, а срок посчитан. nil — бонуса нет: акция не действует или
// аккаунт свой бонус уже получил.
func (r *Repository) GrantPurchaseBonusTx(ctx context.Context, tx pgx.Tx, event *kafkacontracts.BillingPaymentSucceededEvent) (*PurchaseBonus, error) {
	paidAt := event.PaidAt
	if paidAt.IsZero() {
		paidAt = time.Now().UTC()
	}
	terms, err := promo.ForPurchase(ctx, tx, event.PlanCode, event.OrderedAt, paidAt)
	if err != nil || terms == nil {
		return nil, err
	}
	days := terms.Days(event.PlanCode)

	var from, until time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO subscription_grants (
			telegram_id, source, business_key, duration_days, effective_from, effective_until, granted_at
		)
		SELECT telegram_id, $2, $3, $4::int, expires_at, expires_at + make_interval(days => $4::int), now()
		FROM user_subscriptions
		WHERE telegram_id = $1
		ON CONFLICT (telegram_id, source, business_key) DO NOTHING
		RETURNING effective_from, effective_until
	`, event.TelegramID, promo.GrantSource, terms.GrantKey(event.PaymentID), days).Scan(&from, &until)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("record purchase bonus: %w", err)
	}
	until = until.UTC()

	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions SET expires_at = $2, updated_at = now() WHERE telegram_id = $1
	`, event.TelegramID, until); err != nil {
		return nil, fmt.Errorf("extend subscription for purchase bonus: %w", err)
	}
	// Места под устройства оплачены в этом же заказе: бонус удлиняет и их.
	if err := devices.FollowTx(ctx, tx, event.TelegramID, from, until); err != nil {
		return nil, err
	}
	if _, err := r.ensureTokenTx(ctx, tx, event.TelegramID, &until); err != nil {
		return nil, err
	}
	state, err := r.getStateForUpdateTx(ctx, tx, event.TelegramID)
	if err != nil {
		return nil, err
	}
	slog.Info("purchase bonus granted", "telegram_id", event.TelegramID, "campaign", terms.Campaign,
		"plan", string(event.PlanCode), "days", days, "payment_id", event.PaymentID)
	return &PurchaseBonus{Title: terms.Title, Days: days, State: state}, nil
}
