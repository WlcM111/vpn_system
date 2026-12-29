//go:build integration

package billing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// yooOrder создаёт платёж «Способ 2» и возвращает его order_id и payment_id.
func (e *env) yooOrder() (string, string) {
	e.t.Helper()
	cmd := checkoutCmd(kafkacontracts.BillingPaymentProviderYooKassa)
	if err := e.svc.HandleCreateSubscriptionCheckout(context.Background(), cmd); err != nil {
		e.t.Fatal(err)
	}
	return cmd.CommandID, e.order(cmd.CommandID).PaymentID
}

// yooWebhook отправляет уведомление так, как его видит billing за nginx.
func (e *env) yooWebhook(event, paymentID, status, realIP string) int {
	e.t.Helper()
	body, _ := json.Marshal(map[string]any{
		"type": "notification", "event": event,
		// nonce: тело каждого уведомления отличается, дедупликация по
		// отпечатку не должна скрывать ошибки однократного применения.
		"object": map[string]any{"id": paymentID, "status": status, "paid": status == "succeeded", "nonce": newUUID()},
	})
	r := httptest.NewRequest(http.MethodPost, "/webhooks/yookassa/hook-token", bytes.NewReader(body))
	r.RemoteAddr = "172.18.0.1:40000"
	if realIP != "" {
		r.Header.Set("X-Real-IP", realIP)
	}
	w := httptest.NewRecorder()
	e.mux.ServeHTTP(w, r)
	return w.Code
}

func (e *env) channelOf(orderID string) string {
	e.t.Helper()
	var ch string
	if err := e.pool.QueryRow(context.Background(), `SELECT channel FROM payments WHERE order_id=$1`, orderID).Scan(&ch); err != nil {
		e.t.Fatal(err)
	}
	return ch
}

// Уведомление YooKassa не подписано: пока YooKassa сама не подтвердит оплату,
// заказ не меняется.
func TestYooKassaForgedNotificationChangesNothing(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	order, payment := e.yooOrder()
	for _, ev := range [][2]string{{"payment.succeeded", "succeeded"}, {"payment.canceled", "canceled"}} {
		if code := e.yooWebhook(ev[0], payment, ev[1], ""); code != http.StatusOK {
			t.Fatalf("%s: http %d", ev[0], code)
		}
	}
	if st := e.order(order).Status; st != "pending" {
		t.Fatalf("status after forged notifications: %s", st)
	}
	if n := len(e.events("billing.payment_succeeded")) + len(e.events("billing.payment_canceled")); n != 0 {
		t.Fatalf("events after forged notifications: %d", n)
	}
	// Настоящая оплата после подделки проходит.
	e.yoo.pay(payment)
	if code := e.yooWebhook("payment.succeeded", payment, "succeeded", ""); code != http.StatusOK {
		t.Fatalf("real notification: http %d", code)
	}
	if n := len(e.events("billing.payment_succeeded")); n != 1 {
		t.Fatalf("grants %d", n)
	}
}

// Сумма, валюта и номер заказа сверяются с заказом: чужой или неполный платёж
// подписку не выдаёт и попадает на ручную проверку один раз.
func TestYooKassaMismatchGoesToReview(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	for name, fields := range map[string]map[string]any{
		"amount":   {"amount": map[string]any{"value": "1.00", "currency": "RUB"}},
		"currency": {"amount": map[string]any{"value": "89.00", "currency": "USD"}},
		"order_id": {"metadata": map[string]any{"order_id": "someone-else"}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			order, payment := e.yooOrder()
			before := len(e.notifications())
			e.yoo.set(payment, fields)
			e.yoo.pay(payment)
			for range 3 {
				if code := e.yooWebhook("payment.succeeded", payment, "succeeded", ""); code != http.StatusOK {
					t.Fatalf("http %d", code)
				}
			}
			var status, reason string
			if err := e.pool.QueryRow(context.Background(),
				`SELECT status, review_reason FROM payments WHERE order_id=$1`, order).Scan(&status, &reason); err != nil {
				t.Fatal(err)
			}
			if status != "review_required" || reason != "mismatch_"+name {
				t.Fatalf("status=%s reason=%s", status, reason)
			}
			if n := len(e.events("billing.payment_succeeded")); n != 0 {
				t.Fatalf("subscription granted for a mismatched payment: %d", n)
			}
			if n := len(e.notifications()) - before; n != 1 {
				t.Fatalf("review notifications %d, want 1", n)
			}
		})
	}
}

// Одна оплата применяется один раз при любом числе и порядке уведомлений и при
// одновременной сверке.
func TestYooKassaPaymentAppliedOnceUnderConcurrency(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	order, payment := e.yooOrder()
	e.yoo.pay(payment)
	e.makeDue(order)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			if i%4 == 0 {
				_ = e.svc.ReconcileYooKassa(context.Background())
				return
			}
			e.yooWebhook("payment.succeeded", payment, "succeeded", "")
		})
	}
	wg.Wait()
	if n := len(e.events("billing.payment_succeeded")); n != 1 {
		t.Fatalf("grants %d, want 1", n)
	}
	// Поздняя отмена уже оплаченного заказа ничего не меняет.
	e.yoo.set(payment, map[string]any{"status": "canceled", "paid": false})
	e.yooWebhook("payment.canceled", payment, "canceled", "")
	if st := e.order(order).Status; st != "succeeded" {
		t.Fatalf("status after a late cancellation: %s", st)
	}
	if n := len(e.events("billing.payment_canceled")); n != 0 {
		t.Fatalf("cancel events %d", n)
	}
}

func TestYooKassaCancellationAppliedOnce(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	order, payment := e.yooOrder()
	before := len(e.notifications())
	e.yoo.set(payment, map[string]any{"status": "canceled", "cancellation_details": map[string]any{"reason": "expired_on_confirmation"}})
	for range 3 {
		e.yooWebhook("payment.canceled", payment, "canceled", "")
	}
	if st := e.order(order).Status; st != "canceled" {
		t.Fatalf("status %s", st)
	}
	evs := e.events("billing.payment_canceled")
	if len(evs) != 1 || evs[0]["reason"] != "expired_on_confirmation" {
		t.Fatalf("cancel events %v", evs)
	}
	if n := len(e.notifications()) - before; n != 1 {
		t.Fatalf("cancel notifications %d, want 1", n)
	}
}

// Все уведомления потерялись: оплату находит сверка.
func TestYooKassaReconcilerFindsLostPayment(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	order, payment := e.yooOrder()
	if err := e.svc.ReconcileYooKassa(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(e.events("billing.payment_succeeded")); n != 0 {
		t.Fatalf("granted before the first check is due: %d", n)
	}
	e.makeDue(order)
	if err := e.svc.ReconcileYooKassa(ctx); err != nil { // ещё не оплачен
		t.Fatal(err)
	}
	var next *time.Time
	if err := e.pool.QueryRow(ctx, `SELECT next_check_at FROM payments WHERE order_id=$1`, order).Scan(&next); err != nil || next == nil || !next.After(time.Now()) {
		t.Fatalf("next check after a pending answer: %v %v", next, err)
	}
	e.yoo.pay(payment)
	e.makeDue(order)
	if err := e.svc.ReconcileYooKassa(ctx); err != nil {
		t.Fatal(err)
	}
	if o := e.order(order); o.Status != "succeeded" {
		t.Fatalf("status %s", o.Status)
	}
	if n := len(e.events("billing.payment_succeeded")); n != 1 {
		t.Fatalf("grants %d", n)
	}
	// Старый неоплаченный платёж перестаёт проверяться.
	old, _ := e.yooOrder()
	if _, err := e.pool.Exec(ctx, `UPDATE payments SET created_at = now() - interval '8 days' WHERE order_id=$1`, old); err != nil {
		t.Fatal(err)
	}
	e.makeDue(old)
	if err := e.svc.ReconcileYooKassa(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.QueryRow(ctx, `SELECT next_check_at FROM payments WHERE order_id=$1`, old).Scan(&next); err != nil || next != nil {
		t.Fatalf("old order is still scheduled: %v %v", next, err)
	}
}

// Проверка IP работает за nginx: адрес отправителя берётся из X-Real-IP.
func TestYooKassaWebhookIPCheckBehindProxy(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	t.Setenv("YOOKASSA_ENFORCE_IP_CHECK", "true")
	e := newEnv(t)
	_, payment := e.yooOrder()
	e.yoo.pay(payment)
	if code := e.yooWebhook("payment.succeeded", payment, "succeeded", "203.0.113.5"); code != http.StatusNotFound {
		t.Fatalf("foreign address accepted: %d", code)
	}
	if code := e.yooWebhook("payment.succeeded", payment, "succeeded", "185.71.76.5"); code != http.StatusOK {
		t.Fatalf("YooKassa address rejected: %d", code)
	}
	if n := len(e.events("billing.payment_succeeded")); n != 1 {
		t.Fatalf("grants %d", n)
	}
}

// ---------------------------------------------------------------------------
// Оплата с сайта.
// ---------------------------------------------------------------------------

const webReturnURL = "https://house.race-src.com/app/pay/x"

func webCmd(account int64, provider kafkacontracts.BillingPaymentProvider) *kafkacontracts.CreateSubscriptionCheckoutCommand {
	cmd := checkoutCmd(provider)
	cmd.TelegramID = account
	cmd.Channel = kafkacontracts.CheckoutChannelWeb
	cmd.ReturnURL = webReturnURL
	return cmd
}

func (e *env) outcome(commandID string) (outcome, orderID string) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(),
		`SELECT outcome, COALESCE(order_id, '') FROM billing_checkout_requests WHERE command_id=$1`, commandID).Scan(&outcome, &orderID); err != nil {
		e.t.Fatalf("no outcome for %s: %v", commandID, err)
	}
	return outcome, orderID
}

func (e *env) webAccount(email string) int64 {
	e.t.Helper()
	var id int64
	if err := e.pool.QueryRow(context.Background(), `
		INSERT INTO accounts (account_id, email, email_key, email_verified_at)
		VALUES (nextval('account_id_seq'), $1, lower($1), now()) RETURNING account_id`, email).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func TestWebCheckoutIsPlategaOnly(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	acc := e.webAccount("buyer@example.com")
	for _, provider := range []kafkacontracts.BillingPaymentProvider{"yookassa", "", "cryptobot", "PLATEGA2"} {
		cmd := webCmd(acc, provider)
		if err := e.svc.HandleCreateSubscriptionCheckout(ctx, cmd); !errors.Is(err, commonkafka.ErrSkip) {
			t.Fatalf("provider %q: err %v, want ErrSkip", provider, err)
		}
		if o, _ := e.outcome(cmd.CommandID); o != "rejected" {
			t.Fatalf("provider %q: outcome %s", provider, o)
		}
	}
	cmd := webCmd(acc, "platega")
	cmd.Channel = "admin"
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, cmd); !errors.Is(err, commonkafka.ErrSkip) {
		t.Fatalf("unknown channel: %v", err)
	}
	var rows int
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM payments`).Scan(&rows)
	if rows != 0 || e.yoo.creates.Load() != 0 || e.pg.createCount() != 0 || len(e.notifications()) != 0 {
		t.Fatalf("a rejected web checkout left traces: rows=%d yoo=%d platega=%d msgs=%d", rows, e.yoo.creates.Load(), e.pg.createCount(), len(e.notifications()))
	}
	// То же правило держит база.
	_, err := e.pool.Exec(ctx, `
		INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key, provider, channel)
		VALUES ('x', $1, 'subscription_purchase', 'pending', 89, 'RUB', 'x', 'yookassa', 'web')`, acc)
	if err == nil || !strings.Contains(err.Error(), "chk_payments_web_provider") {
		t.Fatalf("database accepted a web order of another provider: %v", err)
	}
}

func TestWebPlategaCheckout(t *testing.T) {
	e := newEnv(t)
	// На сервере PLATEGA_RETURN_URL ведёт в бота; для сайта он не действует.
	e.svc.plategaCfg.ReturnURL = "https://t.me/vpn_house_bot"
	ctx := context.Background()
	acc := e.webAccount("Buyer@Example.com")

	first := webCmd(acc, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, first); err != nil {
		t.Fatal(err)
	}
	if o, id := e.outcome(first.CommandID); o != "created" || id != first.CommandID {
		t.Fatalf("outcome %s %s", o, id)
	}
	if ch := e.channelOf(first.CommandID); ch != "web" {
		t.Fatalf("channel %s", ch)
	}
	req := e.pg.lastCreate()
	if req["return"] != webReturnURL || req["failedUrl"] != webReturnURL {
		t.Fatalf("web buyer must return to the site: %v %v", req["return"], req["failedUrl"])
	}
	if meta, _ := req["metadata"].(map[string]any); meta["user_email"] != "Buyer@Example.com" {
		t.Fatalf("buyer email %v", meta["user_email"])
	}

	// Повторное нажатие и повтор команды — тот же счёт.
	second := webCmd(acc, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, second); err != nil {
		t.Fatal(err)
	}
	if o, id := e.outcome(second.CommandID); o != "reused" || id != first.CommandID {
		t.Fatalf("repeat outcome %s %s", o, id)
	}
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, first); err != nil {
		t.Fatal(err)
	}
	if n := e.pg.createCount(); n != 1 {
		t.Fatalf("invoices %d", n)
	}

	// Ход оплаты с сайта в Telegram не дублируется; подписка выдаётся один раз.
	e.pg.set(e.order(first.CommandID).PaymentID, "CONFIRMED")
	e.makeDue(first.CommandID)
	for range 2 {
		if err := e.svc.ReconcilePlatega(ctx); err != nil {
			t.Fatal(err)
		}
		e.makeDue(first.CommandID)
	}
	evs := e.events("billing.payment_succeeded")
	if len(evs) != 1 || int64(evs[0]["telegram_id"].(float64)) != acc {
		t.Fatalf("grants %v", evs)
	}
	if n := e.notifications(); len(n) != 0 {
		t.Fatalf("telegram messages about a web order: %+v", n)
	}
}

// У пользователя с Telegram счёт из бота и счёт с сайта не подменяют друг
// друга: каждый возвращает туда, где начата оплата.
func TestCheckoutReuseIsPerChannel(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	bot := checkoutCmd("platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, bot); err != nil {
		t.Fatal(err)
	}
	web := webCmd(itTelegram, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, web); err != nil {
		t.Fatal(err)
	}
	if o, id := e.outcome(web.CommandID); o != "created" || id != web.CommandID {
		t.Fatalf("web outcome %s %s", o, id)
	}
	if meta, _ := e.pg.lastCreate()["metadata"].(map[string]any); meta["user_email"] != "5512345678@telegram.org" {
		t.Fatalf("telegram buyer email %v", meta["user_email"])
	}
	if e.channelOf(bot.CommandID) != "bot" || e.channelOf(web.CommandID) != "web" {
		t.Fatal("channels are mixed up")
	}
}

func TestWebCheckoutReportsUnavailableAndFailure(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	acc := e.webAccount("a@example.com")
	// Platega отклонила запрос: страница покажет ошибку по статусу заказа.
	e.pg.setMode("400")
	failed := webCmd(acc, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, failed); err != nil {
		t.Fatal(err)
	}
	if o, id := e.outcome(failed.CommandID); o != "created" || id != failed.CommandID {
		t.Fatalf("outcome %s %s", o, id)
	}
	if st := e.order(failed.CommandID).Status; st != "create_failed" {
		t.Fatalf("status %s", st)
	}
	// Повтор после восстановления создаёт новый счёт.
	e.pg.setMode("ok")
	retry := webCmd(acc, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, retry); err != nil {
		t.Fatal(err)
	}
	if st := e.order(retry.CommandID).Status; st != "pending" {
		t.Fatalf("retry status %s", st)
	}
	// Platega не настроена.
	e.svc.platega = nil
	off := webCmd(acc, "platega")
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, off); err != nil {
		t.Fatal(err)
	}
	if o, id := e.outcome(off.CommandID); o != "unavailable" || id != "" {
		t.Fatalf("outcome %s %q", o, id)
	}
	if n := e.notifications(); len(n) != 0 {
		t.Fatalf("telegram messages %+v", n)
	}
}

// Миграция 0007 на базе с незавершёнными заказами: канал — бот, ожидающие
// платежи YooKassa ставятся на сверку, завершённые не трогаются.
func TestChannelMigrationKeepsOpenOrders(t *testing.T) {
	pool, _ := newDatabase(t, "0007")
	ctx := context.Background()
	for i, st := range []string{"pending", "succeeded", "canceled"} {
		if _, err := pool.Exec(ctx, `
			INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key, payment_id)
			VALUES ($1, 5, 'subscription_purchase', $2, 89, 'RUB', $1, $1)`, "o"+string(rune('0'+i)), st); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 { // повторный прогон безопасен
		applyFile(t, pool, "../../migrations/billing-service/0007_checkout_channel.sql")
	}
	var bots, due int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE channel='bot'), count(*) FILTER (WHERE next_check_at IS NOT NULL) FROM payments`).Scan(&bots, &due); err != nil {
		t.Fatal(err)
	}
	if bots != 3 || due != 1 {
		t.Fatalf("bots=%d due=%d", bots, due)
	}
}
