//go:build integration

package billing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"vpn-platform/internal/accounts"
	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) text(sql string, args ...any) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&s); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return s
}

// subscriber — человек с подпиской на days дней и places местами сверх тарифа.
func (e *env) subscriber(id int64, status string, days, places int) {
	e.t.Helper()
	if accounts.IsTelegramID(id) {
		e.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1) ON CONFLICT DO NOTHING`, id)
	}
	e.exec(`INSERT INTO user_subscriptions (telegram_id, status, expires_at, access_rev)
		VALUES ($1, $2, now() + make_interval(days => $3), 1)`, id, status, days)
	for range places {
		e.exec(`INSERT INTO subscription_device_places (account_id, paid_until, created_payment_id)
			SELECT telegram_id, expires_at, 'seed' FROM user_subscriptions WHERE telegram_id = $1`, id)
	}
}

func deviceCmd(account int64, provider kafkacontracts.BillingPaymentProvider) *kafkacontracts.CreateDeviceCheckoutCommand {
	return &kafkacontracts.CreateDeviceCheckoutCommand{
		Type: kafkacontracts.BillingCommandCreateDeviceCheckout, CommandID: newUUID(), TelegramID: account,
		PaymentProvider: provider, ReturnURL: "https://t.me/vpn_house_bot",
	}
}

func eventPlaces(t *testing.T, ev map[string]any) kafkacontracts.PlacesOrder {
	t.Helper()
	raw, _ := json.Marshal(ev["places"])
	var o kafkacontracts.PlacesOrder
	if err := json.Unmarshal(raw, &o); err != nil {
		t.Fatal(err)
	}
	return o
}

// Места входят в цену тарифа, а событие об оплате несёт их состав.
func TestPlanPriceIncludesPlaces(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.subscriber(itTelegram, "active", 10, 2)

	cmd := checkoutCmd(kafkacontracts.BillingPaymentProviderPlatega)
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	o := e.order(cmd.CommandID)
	if o.Amount != "147.00" { // 89 + 2 × 29
		t.Fatalf("amount %s", o.Amount)
	}
	if pd, _ := e.pg.lastCreate()["paymentDetails"].(map[string]any); fmt.Sprint(pd["amount"]) != "147.00" {
		t.Fatalf("invoice amount %v", pd)
	}
	if n := lastNotification(t, e); !strings.Contains(n.Message, "30 дней — 89 ₽") || !strings.Contains(n.Message, "сверх тарифа: 2 — 58 ₽") || !strings.Contains(n.Message, "К оплате: 147 ₽") {
		t.Fatalf("the buyer must see what the price is made of: %q", n.Message)
	}

	// Повторное нажатие — тот же счёт; изменился состав — новый.
	again := checkoutCmd(kafkacontracts.BillingPaymentProviderPlatega)
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, again); err != nil {
		t.Fatal(err)
	}
	if e.pg.createCount() != 1 {
		t.Fatal("the same order was invoiced twice")
	}
	e.exec(`UPDATE subscription_device_places SET renew = false WHERE id = (SELECT min(id) FROM subscription_device_places)`)
	changed := checkoutCmd(kafkacontracts.BillingPaymentProviderPlatega)
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, changed); err != nil {
		t.Fatal(err)
	}
	if o := e.order(changed.CommandID); o.Amount != "118.00" {
		t.Fatalf("after dropping a place: %s", o.Amount)
	}

	e.pg.set(o.PaymentID, "CONFIRMED")
	e.makeDue(cmd.CommandID)
	if err := e.svc.ReconcilePlatega(ctx); err != nil {
		t.Fatal(err)
	}
	evs := e.events("billing.payment_succeeded")
	if len(evs) != 1 || evs[0]["checkout_type"] != "subscription_purchase" {
		t.Fatalf("events %v", evs)
	}
	if p := eventPlaces(t, evs[0]); len(p.Items) != 2 || p.Items[0].ID == 0 || p.Items[0].Days != 30 || !p.Until.IsZero() {
		t.Fatalf("places %+v", p)
	}
}

func TestPlanWithoutPlacesIsUnchanged(t *testing.T) {
	e := newEnv(t)
	e.subscriber(itTelegram, "active", 10, 0)
	cmd := checkoutCmd(kafkacontracts.BillingPaymentProviderYooKassa)
	if err := e.svc.HandleCreateSubscriptionCheckout(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	if got := e.text(`SELECT amount_value::text || '|' || description || '|' || (places IS NULL) FROM payments WHERE order_id = $1`, cmd.CommandID); got != "89.00|Подписка на сервис защищённого соединения (30 дней)|true" {
		t.Fatalf("order %q", got)
	}
	meta, _ := e.yoo.last["metadata"].(map[string]any)
	if meta["summary"] != nil || meta["order_id"] != cmd.CommandID {
		t.Fatalf("metadata sent to the provider: %v", meta)
	}
	if n := lastNotification(t, e); strings.Contains(n.Message, "сверх тарифа") {
		t.Fatalf("message %q", n.Message)
	}
}

func TestDevicePlaceCheckout(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	ctx := context.Background()
	e.subscriber(itTelegram, "active", 59, 0)

	// Бот, YooKassa.
	cmd := deviceCmd(itTelegram, kafkacontracts.BillingPaymentProviderYooKassa)
	if err := e.svc.HandleCreateDeviceCheckout(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	o := e.order(cmd.CommandID)
	if o.Amount != "57.00" { // 29 ₽ за 30 дней, осталось 59
		t.Fatalf("amount %s", o.Amount)
	}
	if n := lastNotification(t, e); !strings.Contains(n.Message, "Ещё одно место для устройства") || !strings.Contains(n.Message, "57 ₽") || n.PayURL == "" {
		t.Fatalf("message %+v", n)
	}
	e.yoo.pay(o.PaymentID)
	if code := e.yooWebhook("payment.succeeded", o.PaymentID, "succeeded", ""); code != http.StatusOK {
		t.Fatal(code)
	}
	evs := e.events("billing.payment_succeeded")
	if len(evs) != 1 || evs[0]["checkout_type"] != "extra_device" || evs[0]["plan_code"] != nil {
		t.Fatalf("events %v", evs)
	}
	p := eventPlaces(t, evs[0])
	if len(p.Items) != 1 || p.Items[0].ID != 0 || p.Items[0].Days != 59 || time.Until(p.Until) < 58*24*time.Hour {
		t.Fatalf("places %+v", p)
	}

	// Сайт, Platega.
	acc := e.webAccount("buyer@example.com")
	e.subscriber(acc, "active", 20, 0)
	web := deviceCmd(acc, kafkacontracts.BillingPaymentProviderPlatega)
	web.Channel, web.ReturnURL = kafkacontracts.CheckoutChannelWeb, webReturnURL
	if err := e.svc.HandleCreateDeviceCheckout(ctx, web); err != nil {
		t.Fatal(err)
	}
	if out, id := e.outcome(web.CommandID); out != "created" || id != web.CommandID || e.order(id).Amount != "29.00" || e.channelOf(id) != "web" {
		t.Fatalf("outcome %s %s", out, id)
	}
	// Другой способ на сайте запрещён и для мест.
	forged := deviceCmd(acc, kafkacontracts.BillingPaymentProviderYooKassa)
	forged.Channel = kafkacontracts.CheckoutChannelWeb
	if err := e.svc.HandleCreateDeviceCheckout(ctx, forged); !errors.Is(err, commonkafka.ErrSkip) {
		t.Fatalf("yookassa on the site: %v", err)
	}

	// Счёт за место и счёт за тариф не подменяют друг друга.
	plan := webCmd(acc, kafkacontracts.BillingPaymentProviderPlatega)
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if out, id := e.outcome(plan.CommandID); out != "created" || id != plan.CommandID {
		t.Fatalf("plan after a place: %s %s", out, id)
	}
}

func TestDevicePlaceRefusals(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	acc := int64(700)
	for i, c := range []struct {
		status  string
		days    int
		extend  bool
		message string
	}{
		{"trial", 5, false, "сначала выберите тариф"},
		{"expired", -1, false, "нужна действующая подписка"},
		{"active", -1, false, "нужна действующая подписка"},
		{"active", 20, true, "уже оплачены до конца подписки"},
	} {
		id := acc + int64(i)
		e.subscriber(id, c.status, c.days, 0)
		cmd := deviceCmd(id, kafkacontracts.BillingPaymentProviderPlatega)
		cmd.Extend = c.extend
		if err := e.svc.HandleCreateDeviceCheckout(ctx, cmd); err != nil {
			t.Fatal(err)
		}
		if n := lastNotification(t, e); n.TelegramID != id || !strings.Contains(n.Message, c.message) {
			t.Errorf("%s: %+v", c.status, n)
		}
		web := deviceCmd(id, kafkacontracts.BillingPaymentProviderPlatega)
		web.Channel, web.Extend = kafkacontracts.CheckoutChannelWeb, c.extend
		if err := e.svc.HandleCreateDeviceCheckout(ctx, web); err != nil {
			t.Fatal(err)
		}
		if out, _ := e.outcome(web.CommandID); out != "rejected" {
			t.Errorf("%s: web outcome %s", c.status, out)
		}
	}
	if e.pg.createCount() != 0 {
		t.Fatal("an invoice was created for a refused place")
	}
	// Правило держит и база: заказ места без мест невозможен.
	if _, err := e.pool.Exec(ctx, `
		INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key)
		VALUES ('x', 1, 'extra_device', 'pending', 29, 'RUB', 'x')`); err == nil || !strings.Contains(err.Error(), "chk_payments_places") {
		t.Fatalf("a device order without places: %v", err)
	}
}

// Второй платёж по одному счёту — отдельная покупка с тем же составом.
func TestDuplicateTransactionKeepsPlaces(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.subscriber(itTelegram, "active", 20, 0)
	cmd := deviceCmd(itTelegram, kafkacontracts.BillingPaymentProviderPlatega)
	if err := e.svc.HandleCreateDeviceCheckout(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	second := newUUID()
	e.pg.addForeign(second, "CONFIRMED", "29", cmd.CommandID)
	if code := e.callback(second, "CONFIRMED", "29", cmd.CommandID, itSecret); code != http.StatusOK {
		t.Fatal(code)
	}
	e.eventually("duplicate granted", func() bool { return len(e.events("billing.payment_succeeded")) == 1 })
	ev := e.events("billing.payment_succeeded")[0]
	if ev["checkout_type"] != "extra_device" || len(eventPlaces(t, ev).Items) != 1 {
		t.Fatalf("event %v", ev)
	}
}

// Ответ YooKassa на создание потерялся, а человек (или банк) оплатил: заказ
// находится по номеру из metadata, который назвала сама YooKassa.
func TestYooKassaPaymentWithLostResponse(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	ctx := context.Background()
	e.yoo.lose.Store(true)
	cmd := checkoutCmd(kafkacontracts.BillingPaymentProviderYooKassa)
	if err := e.svc.HandleCreateSubscriptionCheckout(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if o := e.order(cmd.CommandID); o.Status != "create_unknown" || o.PaymentID != "" {
		t.Fatalf("order %+v", o)
	}
	var payment string
	for id := range e.yoo.payments {
		payment = id
	}
	e.yoo.pay(payment)
	for range 2 {
		if code := e.yooWebhook("payment.succeeded", payment, "succeeded", ""); code != http.StatusOK {
			t.Fatalf("http %d", code)
		}
	}
	if o := e.order(cmd.CommandID); o.Status != "succeeded" || o.PaymentID != payment {
		t.Fatalf("order %+v", o)
	}
	if evs := e.events("billing.payment_succeeded"); len(evs) != 1 {
		t.Fatalf("grants %d", len(evs))
	}
	// Платёж, о котором YooKassa не знает, не повторяется бесконечно.
	if code := e.yooWebhook("payment.succeeded", newUUID(), "succeeded", ""); code != http.StatusOK {
		t.Fatalf("unknown payment: http %d", code)
	}
}

// Брошенный счёт отменяется, когда человек уже оплатил другой: сообщения об
// отмене нет.
func TestNoCancelMessageAfterAnotherPayment(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	paid, paidID := e.yooOrder()
	e.exec(`UPDATE payments SET created_at = now() - interval '2 hours' WHERE order_id = $1`, paid) // не переиспользуется
	abandoned, abandonedID := e.yooOrder()
	if abandoned == paid {
		t.Fatal("the test needs two orders")
	}
	e.yoo.pay(paidID)
	e.yooWebhook("payment.succeeded", paidID, "succeeded", "")
	before := len(e.notifications())
	e.yoo.set(abandonedID, map[string]any{"status": "canceled"})
	e.yooWebhook("payment.canceled", abandonedID, "canceled", "")
	if n := len(e.notifications()) - before; n != 0 {
		t.Fatalf("messages after a successful payment: %+v", e.notifications()[before:])
	}
}

// profile заводит автосписание по сохранённой карте.
func (e *env) profile(id int64, status, dueIn string) {
	e.t.Helper()
	e.exec(`INSERT INTO billing_recurring_profiles (telegram_id, plan_code, duration_days, amount_value, payment_method_id, auto_renew_enabled, status, next_charge_at, grace_until, last_payment_id)
		VALUES ($1, 'monthly_30d', 30, 89, 'card-1', true, $2, now() + $3::interval, CASE WHEN $2 = 'grace' THEN now() + interval '1 hour' END, 'prev')`, id, status, dueIn)
}

// Второй месяц автосписания применяется так же, как первый.
func TestEveryRenewalIsApplied(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.yoo.auto.Store(true)
	e.subscriber(itTelegram, "active", -1, 1)
	e.exec(`UPDATE subscription_device_places SET paid_until = now() - interval '1 day'`)
	e.profile(itTelegram, "active", "-1 minute")
	for month := 1; month <= 3; month++ {
		if err := e.svc.ProcessDueRenewals(ctx, 10); err != nil {
			t.Fatal(err)
		}
		evs := e.events("billing.payment_succeeded")
		if len(evs) != month {
			t.Fatalf("month %d: %d grants — money is taken, the subscription is not extended", month, len(evs))
		}
		if evs[month-1]["amount_value"] != "118.00" || evs[month-1]["auto_renew_enabled"] != true {
			t.Fatalf("month %d: %v", month, evs[month-1])
		}
		if st := e.text(`SELECT status FROM billing_recurring_profiles`); st != "active" {
			t.Fatalf("profile %s", st)
		}
		e.exec(`UPDATE billing_recurring_profiles SET next_charge_at = now() - make_interval(secs => $1)`, month)
	}
	if n := e.yoo.creates.Load(); n != 3 {
		t.Fatalf("charges %d", n)
	}
}

// Ответ на списание не дошёл: повтор идёт с тем же ключом, деньги не списываются
// дважды.
func TestRenewalWithUnknownOutcomeDoesNotChargeTwice(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.yoo.auto.Store(true)
	e.yoo.lose.Store(true)
	e.subscriber(itTelegram, "active", -1, 0)
	e.profile(itTelegram, "active", "-1 minute")
	if err := e.svc.ProcessDueRenewals(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if st := e.text(`SELECT status || '/' || retry_count FROM billing_recurring_profiles`); st != "processing/0" {
		t.Fatalf("profile after a lost answer: %s", st)
	}
	e.yoo.lose.Store(false)
	e.exec(`UPDATE billing_recurring_profiles SET locked_at = now() - interval '31 minutes'`)
	if err := e.svc.ProcessDueRenewals(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if len(e.yoo.payments) != 1 {
		t.Fatalf("payments at YooKassa: %d, want one", len(e.yoo.payments))
	}
	if evs := e.events("billing.payment_succeeded"); len(evs) != 1 {
		t.Fatalf("grants %d", len(evs))
	}
}

// Пока автосписание не прошло, человек заплатил иначе: льготный период
// закрывается, оплаченный срок никто не обрезает и карту раньше времени не
// списывает.
func TestOtherPaymentClosesGrace(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.subscriber(itTelegram, "active", 30, 0)
	e.profile(itTelegram, "grace", "-1 hour")
	e.exec(`UPDATE billing_recurring_profiles SET retry_count = 3`)
	until := time.Now().Add(30 * 24 * time.Hour)
	if err := e.svc.HandleSubscriptionActivated(ctx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: itTelegram, ActiveUntil: until}); err != nil {
		t.Fatal(err)
	}
	if st := e.text(`SELECT status || '/' || retry_count || '/' || (grace_until IS NULL) || '/' || (next_charge_at > now() + interval '29 days') FROM billing_recurring_profiles`); st != "active/0/true/true" {
		t.Fatalf("profile %s", st)
	}
	e.exec(`UPDATE billing_recurring_profiles SET grace_until = now() - interval '1 second'`)
	if err := e.svc.ProcessExpiredGrace(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if evs := e.events("billing.access_expired"); len(evs) != 0 {
		t.Fatalf("access closed after a payment: %v", evs)
	}

	// Профиль уже взят на списание, а подписку успели продлить.
	e.exec(`UPDATE billing_recurring_profiles SET next_charge_at = now() - interval '1 minute'`)
	if err := e.svc.ProcessDueRenewals(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if e.yoo.creates.Load() != 0 {
		t.Fatal("the card was charged while the subscription is paid")
	}
	if st := e.text(`SELECT status || '/' || (next_charge_at > now() + interval '29 days') FROM billing_recurring_profiles`); st != "active/true" {
		t.Fatalf("profile %s", st)
	}
}

// Разовая оплата без сохранения карты выключает прежнее автосписание, и подписка
// об этом узнаёт.
func TestOneTimePaymentStopsRenewal(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	_, first := e.yooOrder()
	e.yoo.pay(first)
	e.yooWebhook("payment.succeeded", first, "succeeded", "")
	if evs := e.events("billing.auto_renew_disabled"); len(evs) != 0 {
		t.Fatalf("there was no renewal to stop: %v", evs)
	}
	e.profile(itTelegram, "active", "1 day")
	e.exec(`UPDATE payments SET created_at = created_at - interval '1 hour'`)
	_, second := e.yooOrder()
	e.yoo.pay(second)
	e.yooWebhook("payment.succeeded", second, "succeeded", "")
	if evs := e.events("billing.auto_renew_disabled"); len(evs) != 1 {
		t.Fatalf("events %v", evs)
	}
	if st := e.text(`SELECT status FROM billing_recurring_profiles`); st != "disabled" {
		t.Fatalf("profile %s", st)
	}
}

// Оплата не превратилась в дни или место: событие повторяется, пока начисления
// нет, и перестаёт, когда оно появилось.
func TestLostPaymentsAreRepeated(t *testing.T) {
	t.Setenv("YOOKASSA_WEBHOOK_TOKEN", "hook-token")
	e := newEnv(t)
	ctx := context.Background()
	order, payment := e.yooOrder()
	e.yoo.pay(payment)
	e.yooWebhook("payment.succeeded", payment, "succeeded", "")
	repeats := func(want int) {
		t.Helper()
		if err := e.svc.RepeatLostPayments(ctx); err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, ev := range e.events("billing.payment_succeeded") {
			if id, _ := ev["command_id"].(string); strings.HasPrefix(id, "repeat:") {
				n++
				if ev["payment_id"] != payment || ev["order_id"] != order || ev["plan_code"] != "monthly_30d" || ev["duration_days"] != float64(30) {
					t.Fatalf("repeated event %v", ev)
				}
			}
		}
		if n != want {
			t.Fatalf("repeats %d, want %d", n, want)
		}
	}
	repeats(0) // только что оплачено: событие ещё в пути
	e.exec(`UPDATE payments SET paid_at = now() - interval '11 minutes'`)
	repeats(1)
	repeats(1) // следующий — не раньше чем через пять минут
	e.exec(`UPDATE payments SET grant_retry_at = now()`)
	repeats(2)
	e.exec(`UPDATE payments SET grant_retry_at = now()`)
	e.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1) ON CONFLICT DO NOTHING`, itTelegram)
	e.exec(`INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until)
		VALUES ($1, 'paid', $2, 30, now(), now() + interval '30 days')`, itTelegram, payment)
	repeats(2)
}
