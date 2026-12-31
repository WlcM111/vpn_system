package billing

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	commonmetrics "vpn-platform/internal/common/metrics"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Оплачено, но не выдано.
//
// Между «провайдер подтвердил оплату» и «человек получил дни» — очередь и другой
// сервис. Событие может попасть в DLT или обработаться прежней версией, которая
// мест под устройства ещё не знает. Раньше такой случай видел только алерт, а
// чинили его руками.
//
// Воркер сверяет оплаченные заказы с журналами начислений и повторяет событие.
// Повтор безопасен: и дни, и место выдаются по номеру платежа один раз
// (subscription_grants, subscription_place_payments).
// ============================================================================

const (
	lostPaymentTick = 5 * time.Minute
	// lostPaymentAge — через сколько после оплаты начисление точно должно быть.
	lostPaymentAge = 10 * time.Minute
	// lostPaymentWindow — насколько старые оплаты проверяются. Больше нельзя:
	// отметки об обработке старше месяца удаляются (outbox.RunCleanup).
	lostPaymentWindow = 14 * 24 * time.Hour
	lostPaymentBatch  = 100
)

// notGranted — условие «за оплату p ничего не выдано».
const notGranted = `
	p.status = 'succeeded' AND p.payment_id <> ''
	AND p.paid_at BETWEEN now() - $1::interval AND now() - $2::interval
	AND CASE p.checkout_type
		WHEN 'subscription_purchase' THEN
			NOT EXISTS (SELECT 1 FROM subscription_grants g WHERE g.source = 'paid' AND g.business_key = p.payment_id)
		WHEN 'extra_device' THEN
			NOT EXISTS (SELECT 1 FROM subscription_place_payments a WHERE a.payment_id = p.payment_id)
		ELSE false
	END`

// RunLostPaymentsWorker периодически ищет оплаты без начисления.
func RunLostPaymentsWorker(ctx context.Context, svc *Service) {
	ticker := time.NewTicker(lostPaymentTick)
	defer ticker.Stop()
	for {
		passCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		if err := svc.RepeatLostPayments(passCtx); err != nil && ctx.Err() == nil {
			slog.Error("billing: check of paid orders without a grant failed", "err", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RepeatLostPayments — один проход.
func (s *Service) RepeatLostPayments(ctx context.Context) error {
	for {
		n, err := s.repeatLostBatch(ctx)
		if err != nil {
			return err
		}
		if n < lostPaymentBatch {
			break
		}
	}
	var total float64
	if err := s.repo.pool.QueryRow(ctx, `SELECT count(*) FROM payments p WHERE `+notGranted,
		pgInterval(lostPaymentWindow), pgInterval(lostPaymentAge)).Scan(&total); err != nil {
		return fmt.Errorf("count paid orders without a grant: %w", err)
	}
	commonmetrics.BillingPaymentsNotGranted.Set(total)
	return nil
}

type lostPayment struct {
	event   kafkacontracts.BillingPaymentSucceededEvent
	retries int
}

func (s *Service) repeatLostBatch(ctx context.Context) (int, error) {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Следующий повтор — через 5, 10, 20… минут, не реже раза в шесть часов.
	rows, err := tx.Query(ctx, `
		WITH lost AS (
			SELECT p.id FROM payments p
			WHERE `+notGranted+` AND COALESCE(p.grant_retry_at, '-infinity') <= now()
			ORDER BY p.paid_at LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payments p
		SET grant_retries = p.grant_retries + 1,
			grant_retry_at = now() + LEAST(interval '5 minutes' * power(2, LEAST(p.grant_retries, 10)), interval '6 hours')
		FROM lost WHERE p.id = lost.id
		RETURNING p.telegram_id, p.order_id, p.payment_id, p.checkout_type, p.plan_code, p.duration_days,
		          p.amount_value::text, p.currency, p.provider, p.paid_at, p.created_at, p.places,
		          COALESCE(p.metadata->>'charge_source', 'initial'), p.grant_retries
	`, pgInterval(lostPaymentWindow), pgInterval(lostPaymentAge), lostPaymentBatch)
	if err != nil {
		return 0, fmt.Errorf("find paid orders without a grant: %w", err)
	}
	lost, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (lostPayment, error) {
		var l lostPayment
		var places []byte
		e := &l.event
		if err := row.Scan(&e.TelegramID, &e.OrderID, &e.PaymentID, &e.CheckoutType, &e.PlanCode, &e.DurationDays,
			&e.AmountValue, &e.Currency, &e.PaymentProvider, &e.PaidAt, &e.OrderedAt, &places,
			&e.ChargeSource, &l.retries); err != nil {
			return l, err
		}
		var err error
		e.Places, err = parsePlaces(places)
		return l, err
	})
	if err != nil {
		return 0, fmt.Errorf("find paid orders without a grant: %w", err)
	}
	for i := range lost {
		e := &lost[i].event
		e.Type = kafkacontracts.BillingEventPaymentSucceeded
		// Свой номер: первое событие с этим платежом уже отмечено обработанным.
		e.CommandID = "repeat:" + uuid.NewString()
		if err := s.publishBillingEventTx(ctx, tx, e); err != nil {
			return 0, err
		}
		slog.Warn("billing: a paid order has no grant, the event is repeated",
			"order_id", e.OrderID, "payment_id", e.PaymentID, "telegram_id", e.TelegramID, "attempt", lost[i].retries)
	}
	return len(lost), tx.Commit(ctx)
}
