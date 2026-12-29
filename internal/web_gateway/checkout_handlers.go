package web_gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/plans"
	"vpn-platform/internal/promo"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Оплата на сайте — только Platega.
//
// Способ и канал сервер ставит сам, браузер присылает лишь код тарифа. Поля
// provider и channel в запросе — ошибка (request.decode не принимает лишнего).
// Второй рубеж — billing (rejectWebProvider), третий — ограничение
// chk_payments_web_provider в базе.
//
// Номер команды становится номером заказа и адресом страницы ожидания
// /app/pay/<номер>. Возврат с оплаты открывает её же и ничего не подтверждает:
// страница показывает то, что записал billing после проверки у провайдера.
// ============================================================================

func (a *App) handleCheckout(r *request) (any, error) {
	var in struct {
		PlanCode string `json:"plan_code"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	plan, ok := plans.Find(in.PlanCode)
	if !ok {
		return nil, errBadRequest
	}
	ctx, accountID := r.Context(), r.session.AccountID
	if ok, err := a.limits.hit(ctx, limitCheckout, accountKey(accountID)); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	id := uuid.NewString()
	return a.send(ctx, accountID, "checkout", commonkafka.TopicBillingCommands, id, &kafkacontracts.CreateSubscriptionCheckoutCommand{
		Type:            kafkacontracts.BillingCommandCreateSubscriptionCheckout,
		CommandID:       id,
		TelegramID:      accountID,
		PlanCode:        plan.Code,
		ReturnURL:       a.cfg.PublicURL + "/app/pay/" + id,
		PaymentProvider: kafkacontracts.BillingPaymentProviderPlatega,
		Channel:         kafkacontracts.CheckoutChannelWeb,
	})
}

// checkoutView — заказ на странице оплаты.
type checkoutView struct {
	// State: preparing | awaiting | paid | canceled | expired | failed |
	// unavailable | review | refunded.
	State string `json:"state"`
	// PayURL — страница Platega; только у неоплаченного заказа сайта.
	PayURL    string     `json:"pay_url,omitempty"`
	PlanCode  string     `json:"plan_code,omitempty"`
	Days      int        `json:"days,omitempty"`
	AmountRUB string     `json:"amount_rub,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// BonusDays — дни по акции: до оплаты обещанные, после неё начисленные.
	BonusDays int `json:"bonus_days,omitempty"`
	// Applied — оплата уже превратилась в дни подписки.
	Applied bool `json:"applied"`
	// Slow — ответа нет дольше обычного.
	Slow bool `json:"slow"`
}

func (a *App) handleCheckoutStatus(r *request) (any, error) {
	ctx, id := r.Context(), r.PathValue("id")
	at, err := a.ownCommand(ctx, r.session.AccountID, id)
	if err != nil {
		return nil, err
	}
	var outcome, orderID string
	err = a.pool.QueryRow(ctx, `
		SELECT outcome, COALESCE(order_id, '') FROM billing_checkout_requests WHERE command_id = $1
	`, id).Scan(&outcome, &orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return checkoutView{State: "preparing", Slow: time.Since(at) > 20*time.Second}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load checkout request: %w", err)
	}
	if orderID == "" {
		return checkoutView{State: "unavailable"}, nil
	}

	var (
		v         checkoutView
		status    string
		payURL    string
		createdAt time.Time
	)
	// Бонус начисляется вместе с оплатой и продолжает её срок.
	err = a.pool.QueryRow(ctx, `
		SELECT p.status, p.confirmation_url, p.plan_code, p.duration_days,
		       trim_scale(p.amount_value)::text, p.expires_at, p.created_at,
		       g.id IS NOT NULL,
		       COALESCE((SELECT max(b.duration_days) FROM subscription_grants b
		                 WHERE b.telegram_id = g.telegram_id AND b.source = 'promo' AND b.effective_from = g.effective_until), 0)
		FROM payments p
		LEFT JOIN subscription_grants g ON g.source = 'paid' AND g.business_key = p.payment_id AND p.payment_id <> ''
		WHERE p.order_id = $1 AND p.telegram_id = ANY($2) AND p.channel = 'web' AND p.provider = 'platega'
	`, orderID, a.ownIDs(ctx, r.session.AccountID)).Scan(&status, &payURL, &v.PlanCode, &v.Days, &v.AmountRUB, &v.ExpiresAt,
		&createdAt, &v.Applied, &v.BonusDays)
	if errors.Is(err, pgx.ErrNoRows) {
		// В этот момент создавался счёт из бота (in_flight): на сайте его не
		// оплатить, а новый можно выставить повтором.
		if outcome == "in_flight" {
			return checkoutView{State: "failed"}, nil
		}
		return nil, errNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load order: %w", err)
	}
	v.State = orderState(status, v.ExpiresAt, time.Now())
	if v.State == "awaiting" {
		v.PayURL = payURL
	}
	if !v.Applied && (v.State == "preparing" || v.State == "awaiting" || v.State == "paid") {
		if v.BonusDays, err = a.promisedBonus(ctx, r.session.AccountID, kafkacontracts.PlanCode(v.PlanCode), createdAt); err != nil {
			return nil, err
		}
	}
	v.Slow = v.State == "preparing" && time.Since(at) > 20*time.Second
	return v, nil
}

// promisedBonus — сколько дней акция добавит к этому заказу, если его оплатить.
func (a *App) promisedBonus(ctx context.Context, accountID int64, plan kafkacontracts.PlanCode, orderedAt time.Time) (int, error) {
	terms, err := promo.ForPurchase(ctx, a.pool, plan, orderedAt, time.Now())
	if err != nil || terms == nil {
		return 0, err
	}
	spent, err := terms.Spent(ctx, a.pool, accountID)
	if err != nil || spent {
		return 0, err
	}
	return terms.Days(plan), nil
}

// orderState переводит статус заказа billing в состояние для интерфейса.
func orderState(status string, expiresAt *time.Time, now time.Time) string {
	switch status {
	case "local_creating", "provider_creating", "creating":
		return "preparing"
	case "pending", "waiting_for_capture":
		if expiresAt != nil && !expiresAt.After(now) {
			return "expired"
		}
		return "awaiting"
	case "succeeded":
		return "paid"
	case "canceled", "expired":
		return "canceled"
	case "create_failed", "create_unknown", "failed":
		return "failed"
	case "chargebacked", "partially_refunded", "refunded":
		return "refunded"
	}
	return "review" // review_required, disputed и всё, чего интерфейс не знает
}

// historyItem — строка истории: заказ или начисленные дни.
type historyItem struct {
	Kind string `json:"kind"` // payment | grant
	// State — для заказа (см. checkoutView.State).
	State string `json:"state,omitempty"`
	// Source — для начисления: trial | referral | admin | …
	Source    string     `json:"source,omitempty"`
	At        time.Time  `json:"at"`
	PlanCode  string     `json:"plan_code,omitempty"`
	Days      int        `json:"days"`
	AmountRUB string     `json:"amount_rub,omitempty"`
	Provider  string     `json:"provider,omitempty"`
	Channel   string     `json:"channel,omitempty"`
	Until     *time.Time `json:"until,omitempty"`
	// OrderID — только у заказа сайта, который ещё можно оплатить.
	OrderID string `json:"order_id,omitempty"`
}

// handleHistory показывает все операции аккаунта, в том числе из бота. Ссылки
// на оплату здесь нет ни у одного заказа: продолжить можно только заказ сайта,
// и только через его страницу.
func (a *App) handleHistory(r *request) (any, error) {
	ctx := r.Context()
	rows, err := a.pool.Query(ctx, `
		SELECT kind, status, source, at, plan_code, days, amount, provider, channel, until, order_id, expires_at FROM (
			SELECT 'payment' AS kind, status, '' AS source, COALESCE(paid_at, created_at) AS at, plan_code,
			       duration_days AS days, trim_scale(amount_value)::text AS amount, provider, channel,
			       NULL::timestamptz AS until, order_id, expires_at
			FROM payments
			WHERE telegram_id = ANY($1) AND checkout_type = 'subscription_purchase'
			UNION ALL
			SELECT 'payment', CASE status WHEN 'paid' THEN 'succeeded' WHEN 'active' THEN 'pending' ELSE status END,
			       '', COALESCE(paid_at, created_at), plan_code, duration_days, '', 'cryptobot', 'bot',
			       NULL, order_id, expires_at
			FROM crypto_invoices WHERE telegram_id = ANY($1)
			UNION ALL
			SELECT 'grant', '', source, granted_at, '', duration_days, '', '', '', effective_until, '', NULL
			FROM subscription_grants WHERE telegram_id = ANY($1) AND source <> 'paid'
		) h
		ORDER BY at DESC LIMIT 200
	`, a.ownIDs(ctx, r.session.AccountID))
	if err != nil {
		return nil, fmt.Errorf("load history: %w", err)
	}
	now := time.Now()
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (historyItem, error) {
		var h historyItem
		var status, orderID string
		var expiresAt *time.Time
		if err := row.Scan(&h.Kind, &status, &h.Source, &h.At, &h.PlanCode, &h.Days, &h.AmountRUB,
			&h.Provider, &h.Channel, &h.Until, &orderID, &expiresAt); err != nil {
			return h, err
		}
		if h.Kind == "payment" {
			h.State = orderState(status, expiresAt, now)
			if h.Channel == "web" && h.Provider == "platega" && h.State == "awaiting" {
				h.OrderID = orderID
			}
		}
		return h, nil
	})
	if err != nil {
		return nil, fmt.Errorf("load history: %w", err)
	}
	return map[string]any{"items": items}, nil
}
