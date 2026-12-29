package billing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"vpn-platform/internal/billing/platega"
	commonmetrics "vpn-platform/internal/common/metrics"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Состояние платежа YooKassa.
//
// Уведомление YooKassa не подписано, поэтому оно только сообщает, какой платёж
// перепроверить. Решение принимается по ответу GET /payments/{id}: статус,
// сумма, валюта и номер заказа из metadata. Так поддельное уведомление ничего
// не меняет, а порядок и повторы событий не важны.
//
// Тот же код вызывает воркер сверки: YooKassa повторяет уведомление только
// сутки, и если оно не дошло, оплату находит сверка.
//
// Источник: https://yookassa.ru/developers/using-api/webhooks (28.12.2026).
// ============================================================================

const (
	yooStatusPending = "pending"
	yooStatusCapture = "waiting_for_capture"
	yooStatusPaid    = "succeeded"
	yooStatusCancel  = "canceled"

	yooKassaReconcileTick  = 30 * time.Second
	yooKassaReconcileBatch = 50
	yooKassaCheckLease     = 2 * time.Minute
	// yooKassaCheckWindow — сколько после создания сверять неоплаченный платёж.
	yooKassaCheckWindow = 7 * 24 * time.Hour
)

// fetchYooKassaPayment запрашивает платёж у YooKassa.
func (s *Service) fetchYooKassaPayment(ctx context.Context, paymentID string) (*yooKassaPaymentResponse, json.RawMessage, error) {
	if strings.TrimSpace(paymentID) == "" {
		return nil, nil, fmt.Errorf("empty payment id for verification")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.YooKassaAPIBase+"/payments/"+paymentID, nil)
	if err != nil {
		return nil, nil, err
	}
	req.SetBasicAuth(s.cfg.ShopID, s.cfg.SecretKey)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("verify yookassa payment http: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, &yooKassaHTTPError{StatusCode: resp.StatusCode, Body: truncateText(string(raw), 1000)}
	}
	var parsed yooKassaPaymentResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, nil, fmt.Errorf("decode verify payment: %w", err)
	}
	return &parsed, raw, nil
}

// yooKassaMismatch сверяет платёж YooKassa с заказом. Пустая строка — всё
// сходится, иначе — что именно не совпало.
func yooKassaMismatch(rec *PaymentRecord, p *yooKassaPaymentResponse) string {
	if p.ID != rec.PaymentID {
		return "payment_id"
	}
	want, err := platega.ParseDecimalMinor(rec.AmountValue)
	if err != nil {
		return "order_amount"
	}
	got, err := platega.ParseDecimalMinor(p.Amount.Value)
	if err != nil || got != want {
		return "amount"
	}
	if !strings.EqualFold(strings.TrimSpace(p.Amount.Currency), strings.TrimSpace(rec.Currency)) {
		return "currency"
	}
	if own := rec.Metadata["order_id"]; own != "" && p.Metadata["order_id"] != own {
		return "order_id"
	}
	return ""
}

// syncYooKassaPayment приводит заказ в соответствие с YooKassa. Повторный и
// параллельный вызов безопасен: эффект оплаты и отмены применяет тот, кто
// первым отметил заказ в базе.
func (s *Service) syncYooKassaPayment(ctx context.Context, record *PaymentRecord) error {
	if record == nil {
		return fmt.Errorf("nil payment record")
	}
	p, raw, err := s.fetchYooKassaPayment(ctx, record.PaymentID)
	if err != nil {
		return err
	}

	switch p.Status {
	case yooStatusPaid:
		if !p.Paid {
			return fmt.Errorf("payment %s: status succeeded but paid=false", record.PaymentID)
		}
		if what := yooKassaMismatch(record, p); what != "" {
			return s.reviewYooKassaPayment(ctx, record, what)
		}
		return s.handlePaymentSucceeded(ctx, record, p, raw)

	case yooStatusCancel:
		return s.handlePaymentCanceled(ctx, record, p, raw)

	case yooStatusPending, yooStatusCapture:
		return s.repo.MarkYooKassaWaiting(ctx, record.PaymentID, p.Status, yooKassaCheckDelay(time.Since(record.CreatedAt)))

	default:
		slog.Warn("yookassa: unknown payment status", "payment_id", record.PaymentID, "status", truncateText(p.Status, 40))
		return nil
	}
}

// reviewYooKassaPayment — деньги получены, но платёж не соответствует заказу.
// Подписка автоматически не выдаётся: решение за оператором.
func (s *Service) reviewYooKassaPayment(ctx context.Context, record *PaymentRecord, mismatch string) error {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	first, err := s.repo.MarkYooKassaReviewTx(ctx, tx, record.PaymentID, "mismatch_"+mismatch)
	if err != nil || !first {
		return err
	}
	slog.Error("yookassa payment does not match the order, manual review required",
		"order_id", record.OrderID, "payment_id", record.PaymentID, "mismatch", mismatch)
	if err := s.publishNotificationTx(ctx, tx, &kafkacontracts.TgNotification{
		TelegramID: record.TelegramID,
		Message: "🔎 Платёж " + methodLabelYooKassa + " получен, но требует ручной проверки. " +
			"Подписка будет активирована после неё.\n\nЕсли есть вопросы — напишите в поддержку.",
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// yooKassaCheckDelay — через сколько перепроверить неоплаченный платёж. Свежие
// заказы проверяются часто, старые — редко; ноль — больше не проверять.
func yooKassaCheckDelay(age time.Duration) time.Duration {
	switch {
	case age < 15*time.Minute:
		return time.Minute
	case age < time.Hour:
		return 5 * time.Minute
	case age < 24*time.Hour:
		return 30 * time.Minute
	case age < yooKassaCheckWindow:
		return 6 * time.Hour
	default:
		return 0
	}
}

// ReconcileYooKassa — один проход сверки платежей, по которым не пришло
// окончательного уведомления.
func (s *Service) ReconcileYooKassa(ctx context.Context) error {
	if s.cfg.ShopID == "" || s.cfg.SecretKey == "" {
		return nil
	}
	due, err := s.repo.ClaimDueYooKassaChecks(ctx, yooKassaReconcileBatch, yooKassaCheckLease)
	if err != nil {
		return err
	}
	for i := range due {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rec := &due[i]
		opCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := s.syncYooKassaPayment(opCtx, rec)
		cancel()
		if err == nil {
			continue
		}
		slog.Warn("yookassa: status check failed", "order_id", rec.OrderID, "payment_id", rec.PaymentID, "err", err)
		delay := yooKassaCheckDelay(time.Since(rec.CreatedAt))
		var httpErr *yooKassaHTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound && time.Since(rec.CreatedAt) > 24*time.Hour {
			delay = 0 // YooKassa такого платежа не знает: повторы ничего не дадут
		}
		if err := s.repo.MarkYooKassaCheckError(ctx, rec.PaymentID, delay, err.Error()); err != nil {
			return err
		}
	}
	return nil
}

// RunYooKassaReconciler периодически запускает сверку. Работает и при
// выключенном «Способе 2»: уже созданные платежи должны быть зачислены.
func RunYooKassaReconciler(ctx context.Context, svc *Service) {
	ticker := time.NewTicker(yooKassaReconcileTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			passCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
			if err := svc.ReconcileYooKassa(passCtx); err != nil && ctx.Err() == nil {
				slog.Error("yookassa reconcile pass failed", "err", err)
			}
			cancel()
		}
	}
}

// ---------------------------------------------------------------------------
// Записи в payments.
// ---------------------------------------------------------------------------

// ClaimYooKassaPaidTx отмечает заказ оплаченным. false — оплату уже применил
// другой обработчик (повтор уведомления, сверка). Признак применения —
// paid_at, а не status: статус мог записаться раньше, чем выполнился эффект.
func (r *Repository) ClaimYooKassaPaidTx(ctx context.Context, tx pgx.Tx, paymentID, paymentMethodID string, raw json.RawMessage) (bool, error) {
	tag, err := tx.Exec(ctx, `
		UPDATE payments
		SET status = 'succeeded',
			provider_status = 'succeeded',
			paid_at = now(),
			next_check_at = NULL,
			last_error = '',
			payment_method_id = COALESCE(NULLIF($2, ''), payment_method_id),
			raw_response = $3::jsonb,
			updated_at = now()
		WHERE payment_id = $1 AND provider = 'yookassa' AND paid_at IS NULL
	`, paymentID, paymentMethodID, jsonOrEmpty(raw))
	if err != nil {
		return false, fmt.Errorf("claim yookassa paid: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimYooKassaCanceledTx отмечает заказ отменённым. false — отмена уже
// обработана либо заказ оплачен.
func (r *Repository) ClaimYooKassaCanceledTx(ctx context.Context, tx pgx.Tx, paymentID, reason string, raw json.RawMessage) (bool, error) {
	tag, err := tx.Exec(ctx, `
		UPDATE payments
		SET status = 'canceled',
			provider_status = 'canceled',
			next_check_at = NULL,
			cancellation_reason = COALESCE(NULLIF($2, ''), cancellation_reason),
			raw_response = $3::jsonb,
			updated_at = now()
		WHERE payment_id = $1 AND provider = 'yookassa'
		  AND paid_at IS NULL AND status NOT IN ('canceled', 'succeeded')
	`, paymentID, reason, jsonOrEmpty(raw))
	if err != nil {
		return false, fmt.Errorf("claim yookassa canceled: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkYooKassaReviewTx ставит заказ на ручную проверку. false — уже стоит.
func (r *Repository) MarkYooKassaReviewTx(ctx context.Context, tx pgx.Tx, paymentID, reason string) (bool, error) {
	tag, err := tx.Exec(ctx, `
		UPDATE payments
		SET status = 'review_required',
			provider_status = 'succeeded',
			review_reason = $2,
			next_check_at = NULL,
			updated_at = now()
		WHERE payment_id = $1 AND provider = 'yookassa'
		  AND paid_at IS NULL AND status <> 'review_required'
	`, paymentID, reason)
	if err != nil {
		return false, fmt.Errorf("mark yookassa review: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkYooKassaWaiting — платёж ещё не оплачен: сохраняет статус и время
// следующей проверки (нулевая задержка — проверки закончены).
func (r *Repository) MarkYooKassaWaiting(ctx context.Context, paymentID, status string, delay time.Duration) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE payments
		SET status = $2,
			provider_status = $2,
			next_check_at = CASE WHEN $3::interval > interval '0' THEN now() + $3::interval END,
			last_error = '',
			updated_at = now()
		WHERE payment_id = $1 AND provider = 'yookassa'
		  AND paid_at IS NULL AND status IN ('pending', 'waiting_for_capture')
	`, paymentID, status, pgInterval(delay))
	if err != nil {
		return fmt.Errorf("mark yookassa waiting: %w", err)
	}
	return nil
}

// MarkYooKassaCheckError переносит неудавшуюся проверку.
func (r *Repository) MarkYooKassaCheckError(ctx context.Context, paymentID string, delay time.Duration, errText string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE payments
		SET next_check_at = CASE WHEN $2::interval > interval '0' THEN now() + $2::interval END,
			last_error = $3,
			updated_at = now()
		WHERE payment_id = $1 AND provider = 'yookassa' AND paid_at IS NULL
	`, paymentID, pgInterval(delay), truncateText(errText, 500))
	if err != nil {
		return fmt.Errorf("mark yookassa check error: %w", err)
	}
	return nil
}

// ClaimDueYooKassaChecks захватывает платежи, которым пора сверить статус.
func (r *Repository) ClaimDueYooKassaChecks(ctx context.Context, limit int, lease time.Duration) ([]PaymentRecord, error) {
	rows, err := r.pool.Query(ctx, `
		WITH due AS (
			SELECT id
			FROM payments
			WHERE next_check_at IS NOT NULL
			  AND next_check_at <= now()
			  AND provider = 'yookassa'
			  AND payment_id <> ''
			  AND paid_at IS NULL
			ORDER BY next_check_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payments p
		SET next_check_at = now() + $2::interval,
			check_attempts = p.check_attempts + 1,
			updated_at = now()
		FROM due
		WHERE p.id = due.id
		RETURNING
			p.order_id, p.telegram_id, p.checkout_type, p.plan_code, p.duration_days,
			p.payment_id, p.status, p.amount_value::text, p.currency, p.description,
			p.confirmation_url, p.idempotence_key, p.save_payment_method,
			COALESCE(p.payment_method_id, ''),
			COALESCE(p.cancellation_reason, ''),
			p.metadata, p.raw_response, p.created_at, p.updated_at
	`, limit, pgInterval(lease))
	if err != nil {
		return nil, fmt.Errorf("claim due yookassa checks: %w", err)
	}
	defer rows.Close()
	var out []PaymentRecord
	for rows.Next() {
		rec, err := r.scanPayment(rows, "scan due yookassa payment")
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

func jsonOrEmpty(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	return string(raw)
}

// countYooKassaPayment увеличивает общий счётчик оплат после фиксации.
func countYooKassaPayment(result string) {
	commonmetrics.BillingPaymentsTotal.WithLabelValues(result).Inc()
}
