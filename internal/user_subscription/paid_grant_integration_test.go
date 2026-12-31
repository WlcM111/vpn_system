//go:build integration

package user_subscription

import (
	"context"
	"fmt"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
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

// Доступ закончился и оплачен снова: приложение на Hysteria2 само не
// переподключится, и человеку об этом говорят. Новичку и тому, кто продлил
// вовремя, переподключаться не нужно.
func TestReturningCustomerIsToldToReconnect(t *testing.T) {
	pool := setupSubscriptionDB(t)
	svc := NewService(NewRepository(pool), "http://localhost/sub/", "LT")
	seedSubscription(t, pool, svc, 601, "active", "monthly_30d", "", 10*24*time.Hour, 0)
	seedSubscription(t, pool, svc, 602, "expired", "monthly_30d", "", -2*time.Hour, 0)
	seedSubscription(t, pool, svc, 603, "trial", "monthly_30d", "", -time.Minute, 0) // закончился, но ещё не закрыт

	for telegramID, want := range map[int64]int{601: 0, 602: 1, 603: 1, 604: 0} {
		if err := svc.HandleBillingPaymentSucceeded(context.Background(), &kafkacontracts.BillingPaymentSucceededEvent{
			Type: kafkacontracts.BillingEventPaymentSucceeded, TelegramID: telegramID, PaymentID: fmt.Sprintf("p-%d", telegramID),
			CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription, PlanCode: "monthly_30d", DurationDays: 30, PaidAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		messages := readPeriodState(t, pool, telegramID).messages
		if countMessages(messages, "Оплата прошла успешно") != 1 || countMessages(messages, "выключите его и включите снова") != want {
			t.Errorf("%d: ожидалось напоминаний о переподключении: %d, сообщения: %q", telegramID, want, messages)
		}
	}
}
