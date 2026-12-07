//go:build integration

package user_subscription

import (
	"context"
	"testing"
	"time"
)

// ============================================================================
// Журнал начислений по оплате: интервал записи совпадает с тем, на который
// реально продлена подписка, — и при продлении действующей подписки, и при
// оплате после истечения.
//
//   go test -tags=integration ./internal/user_subscription/ -run PaidGrant
// ============================================================================

func activatePaid(t *testing.T, svc *Service, telegramID int64, paymentID string, days int) {
	t.Helper()
	ctx := context.Background()
	tx, err := svc.repo.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, _, err := svc.repo.ActivatePaidTx(ctx, tx, telegramID, "LT", "monthly_30d", days, paymentID, false); err != nil {
		t.Fatalf("ActivatePaidTx: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func paidGrantWindow(t *testing.T, svc *Service, telegramID int64, paymentID string) (from, until time.Time) {
	t.Helper()
	if err := svc.repo.pool.QueryRow(context.Background(), `
		SELECT effective_from, effective_until FROM subscription_grants
		WHERE telegram_id = $1 AND source = 'paid' AND business_key = $2`,
		telegramID, paymentID).Scan(&from, &until); err != nil {
		t.Fatalf("grant for %s: %v", paymentID, err)
	}
	return from, until
}

func TestPaidGrantRecordsActualExtensionWindow(t *testing.T) {
	pool := setupSubscriptionDB(t)
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")

	// Действующая подписка ещё на 10 дней: оплата продлевает от её конца.
	seedSubscription(t, pool, svc, 501, "active", "monthly_30d", "", 10*24*time.Hour, 0)
	_, before := subscriptionState(t, pool, 501)
	activatePaid(t, svc, 501, "pay-active", 30)
	_, after := subscriptionState(t, pool, 501)
	from, until := paidGrantWindow(t, svc, 501, "pay-active")
	if !from.Equal(before) {
		t.Fatalf("effective_from = %v, ожидался конец прежнего срока %v", from, before)
	}
	if !until.Equal(after) {
		t.Fatalf("effective_until = %v, а подписка продлена до %v", until, after)
	}
	if got := until.Sub(from); got != 30*24*time.Hour {
		t.Fatalf("интервал начисления %v, ожидалось 30 дней", got)
	}

	// Повторная доставка того же платежа ничего не меняет.
	activatePaid(t, svc, 501, "pay-active", 30)
	if _, again := subscriptionState(t, pool, 501); !again.Equal(after) {
		t.Fatalf("повтор платежа изменил срок: %v, было %v", again, after)
	}

	// Истёкшая подписка: продление от момента оплаты.
	seedExpired(t, pool, svc, 502, "expired")
	start := time.Now().UTC()
	activatePaid(t, svc, 502, "pay-expired", 30)
	_, after = subscriptionState(t, pool, 502)
	from, until = paidGrantWindow(t, svc, 502, "pay-expired")
	if from.Before(start.Add(-time.Minute)) || from.After(time.Now().UTC().Add(time.Minute)) {
		t.Fatalf("effective_from = %v, ожидался момент оплаты (около %v)", from, start)
	}
	if !until.Equal(after) {
		t.Fatalf("effective_until = %v, а подписка продлена до %v", until, after)
	}
}
