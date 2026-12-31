//go:build integration

package user_subscription

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/referrals"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Устройства и места в жизненном цикле подписки, а также события, пришедшие не
// в свой черёд.
// ============================================================================

type deviceEnv struct {
	t    *testing.T
	pool *pgxpool.Pool
	svc  *Service
	ctx  context.Context
}

func newDeviceEnv(t *testing.T) *deviceEnv {
	pool := setupSubscriptionDB(t)
	return &deviceEnv{t: t, pool: pool, svc: NewService(NewRepository(pool), "http://localhost/sub/", "LT"), ctx: context.Background()}
}

func (e *deviceEnv) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *deviceEnv) exec(sql string, args ...any) {
	e.t.Helper()
	_, err := e.pool.Exec(e.ctx, sql, args...)
	if err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *deviceEnv) text(sql string, args ...any) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(e.ctx, sql, args...).Scan(&s); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return s
}

func (e *deviceEnv) buy(id int64, days int, payment string, places *kafkacontracts.PlacesOrder) {
	e.t.Helper()
	ev := purchase(id, kafkacontracts.PlanCodeMonthly, days, payment, -time.Minute, 0)
	ev.Places = places
	e.must(e.svc.HandleBillingPaymentSucceeded(e.ctx, ev))
}

func (e *deviceEnv) buyPlace(id int64, payment string, places *kafkacontracts.PlacesOrder) {
	e.t.Helper()
	e.must(e.svc.HandleBillingPaymentSucceeded(e.ctx, &kafkacontracts.BillingPaymentSucceededEvent{
		Type: kafkacontracts.BillingEventPaymentSucceeded, CheckoutType: kafkacontracts.BillingCheckoutTypeExtraDevice,
		TelegramID: id, OrderID: "o-" + payment, PaymentID: payment, AmountValue: "29.00", Currency: "RUB", PaidAt: time.Now(), Places: places,
	}))
}

func (e *deviceEnv) view(id int64) *devices.View {
	e.t.Helper()
	v, err := devices.Load(e.ctx, e.pool, devices.DefaultPricing, id, time.Now().UTC())
	e.must(err)
	return v
}

func (e *deviceEnv) connect(id int64, number int) devices.Verdict {
	e.t.Helper()
	var a devices.Admission
	e.must(pgx.BeginFunc(e.ctx, e.pool, func(tx pgx.Tx) (err error) {
		a, err = devices.AdmitTx(e.ctx, tx, id, devices.IdentityFromRequest(http.Header{
			"X-Hwid": {fmt.Sprintf("device-number-%d", number)}, "X-Device-Model": {fmt.Sprintf("Phone %d", number)}, "User-Agent": {"Happ/3.18.3"},
		}), true, time.Now().UTC())
		return err
	}))
	return a.Verdict
}

func (e *deviceEnv) events(eventType string, id int64) []map[string]any {
	e.t.Helper()
	rows, err := e.pool.Query(e.ctx, `SELECT payload FROM event_outbox WHERE event_type = $1 AND message_key = $2 ORDER BY id`, eventType, fmt.Sprint(id))
	e.must(err)
	raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	e.must(err)
	var out []map[string]any
	for _, raw := range raws {
		var m map[string]any
		e.must(json.Unmarshal(raw, &m))
		out = append(out, m)
	}
	return out
}

func (e *deviceEnv) lastMessage(id int64) string {
	e.t.Helper()
	list := e.events("tg.notification", id)
	if len(list) == 0 {
		e.t.Fatal("no messages")
	}
	return list[len(list)-1]["message"].(string)
}

func (e *deviceEnv) daysLeft(id int64) float64 {
	e.t.Helper()
	var d float64
	e.must(e.pool.QueryRow(e.ctx, `SELECT extract(epoch FROM expires_at - now()) / 86400 FROM user_subscriptions WHERE telegram_id = $1`, id).Scan(&d))
	return d
}

func about(got, want float64) bool { return got > want-0.01 && got < want+0.01 }

func TestPlaceIsBoughtOnceAndRenewedWithThePlan(t *testing.T) {
	e := newDeviceEnv(t)
	const id = 501
	e.buy(id, 30, "p1", nil)
	order := e.view(id).Add.Order()
	for range 3 { // повторная доставка
		e.buyPlace(id, "place-1", order)
	}
	v := e.view(id)
	if v.Limit != 6 || len(v.Places) != 1 || !v.Places[0].PaidUntil.Equal(v.Sub.ExpiresAt) {
		t.Fatalf("after the purchase: %+v", v)
	}
	if m := e.lastMessage(id); !strings.Contains(m, "Мест для устройств в подписке: *6*") {
		t.Fatalf("message %q", m)
	}
	if n := len(e.events("subscription.activated", id)); n != 1 {
		t.Fatalf("a place must not look like a subscription purchase: %d activations", n)
	}

	// Продление тарифа вместе с местом и бонусом: место живёт столько же.
	openBonus(t, e.pool, "gift", -time.Hour, 5*day, [4]int{30, 30, 30, 30}, true)
	e.buy(id, 30, "p2", v.Plan(devices.DefaultPricing, 30).Order())
	v = e.view(id)
	if !about(e.daysLeft(id), 90) || !v.Places[0].PaidUntil.Equal(v.Sub.ExpiresAt) || v.Limit != 6 {
		t.Fatalf("after the renewal: %.2f days, place until %v, subscription until %v", e.daysLeft(id), v.Places[0].PaidUntil, v.Sub.ExpiresAt)
	}

	// Продлил без места (исключил его): место доживает свой срок.
	e.must(pgx.BeginFunc(e.ctx, e.pool, func(tx pgx.Tx) error {
		_, err := devices.DropPlaceTx(e.ctx, tx, id, devices.ActorBot, time.Now())
		return err
	}))
	v = e.view(id)
	e.buy(id, 30, "p3", v.Plan(devices.DefaultPricing, 30).Order())
	after := e.view(id)
	if !after.Places[0].PaidUntil.Equal(v.Places[0].PaidUntil) || !about(e.daysLeft(id), 120) {
		t.Fatalf("the excluded place moved: %v", after.Places[0])
	}
}

// Место оплачено после окончания подписки: деньги не пропадают.
func TestPlacePaidAfterExpiry(t *testing.T) {
	e := newDeviceEnv(t)
	const id = 502
	e.buy(id, 30, "p1", nil)
	order := e.view(id).Add.Order()
	order.Until = time.Now().Add(-time.Hour)
	e.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now() - interval '1 hour' WHERE telegram_id = $1`, id)
	e.buyPlace(id, "late", order)
	if m := e.lastMessage(id); !strings.Contains(m, "как только вы продлите подписку") {
		t.Fatalf("message %q", m)
	}
	e.buy(id, 30, "p2", nil)
	if v := e.view(id); v.Limit != 6 {
		t.Fatalf("limit %d", v.Limit)
	}
}

func TestWorkerFreesExpiredPlacesAndTellsTheOwner(t *testing.T) {
	e := newDeviceEnv(t)
	const id = 503
	e.buy(id, 30, "p1", nil)
	e.buyPlace(id, "place", e.view(id).Add.Order())
	for n := 1; n <= 6; n++ {
		if v := e.connect(id, n); v != devices.VerdictActive {
			t.Fatalf("device %d: %s", n, v)
		}
	}
	now := time.Now().UTC()
	e.must(e.svc.ProcessDevices(e.ctx, now))
	if n := len(e.events("subscription.devices_changed", id)); n != 0 {
		t.Fatalf("nothing changed yet: %d", n)
	}
	e.exec(`UPDATE subscription_device_places SET paid_until = now() - interval '1 minute'`)
	for range 2 {
		e.must(e.svc.ProcessDevices(e.ctx, time.Now().UTC()))
	}
	if n := len(e.events("subscription.devices_changed", id)); n != 1 {
		t.Fatalf("events %d, want 1", n)
	}
	if m := e.lastMessage(id); !strings.Contains(m, "Phone 6") || strings.Contains(m, "Phone 5") {
		t.Fatalf("message %q", m)
	}
	if v := e.view(id); len(v.Active) != 5 {
		t.Fatalf("active %d", len(v.Active))
	}

	// Подписка закончилась вместе с местом: второго сообщения нет.
	e.buyPlace(id, "place-2", e.view(id).Add.Order())
	e.connect(id, 6)
	before := len(e.events("tg.notification", id))
	e.exec(`UPDATE subscription_device_places SET paid_until = now() - interval '1 minute'`)
	e.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now() - interval '1 minute' WHERE telegram_id = $1`, id)
	e.must(e.svc.ProcessDevices(e.ctx, time.Now().UTC()))
	if n := len(e.events("tg.notification", id)) - before; n != 0 {
		t.Fatalf("messages about a device of an ended subscription: %d", n)
	}
	if v := e.view(id); len(v.Active) != 5 {
		t.Fatalf("active %d", len(v.Active))
	}
}

func TestSharedKeyNoticesAndDeadline(t *testing.T) {
	e := newDeviceEnv(t)
	for id := int64(510); id < 513; id++ {
		e.buy(id, 90, fmt.Sprintf("p%d", id), nil)
		e.must(pgx.BeginFunc(e.ctx, e.pool, func(tx pgx.Tx) error {
			_, err := devices.EnsureSharedTx(e.ctx, tx, id, time.Now().UTC())
			return err
		}))
	}
	e.exec(`UPDATE subscription_devices SET last_traffic_at = now() WHERE account_id IN (510, 511)`)
	total := func() int {
		n := 0
		for id := int64(510); id < 513; id++ {
			for _, m := range e.events("tg.notification", id) {
				if strings.Contains(m["message"].(string), "Обновите подписку в приложении") {
					n++
				}
			}
		}
		return n
	}
	for _, step := range []struct {
		left string
		want int
	}{{"20 days", 0}, {"6 days", 2}, {"5 days", 2}, {"20 hours", 4}, {"10 hours", 4}} {
		e.exec(`UPDATE subscription_device_policy SET shared_until = now() + $1::interval`, step.left)
		e.must(e.svc.ProcessDevices(e.ctx, time.Now().UTC()))
		if got := total(); got != step.want {
			t.Fatalf("%s before the deadline: %d notices, want %d", step.left, got, step.want)
		}
	}
	e.exec(`UPDATE subscription_device_policy SET shared_until = now()`)
	e.must(e.svc.ProcessDevices(e.ctx, time.Now().UTC().Add(time.Second)))
	for id := int64(510); id < 513; id++ {
		if n := len(e.events("subscription.devices_changed", id)); n != 1 {
			t.Fatalf("account %d: %d events", id, n)
		}
	}
	if left := e.text(`SELECT count(*)::text FROM subscription_devices WHERE status = 'active'`); left != "0" {
		t.Fatalf("shared keys left: %s", left)
	}
}

// Рубильник выключен: предел не действует и ключи не снимаются.
func TestDeviceLimitSwitch(t *testing.T) {
	t.Setenv("DEVICE_LIMIT_ENABLED", "false")
	e := newDeviceEnv(t)
	e.buy(520, 30, "p", nil)
	e.exec(`INSERT INTO subscription_devices (account_id, hwid_hash, status, added_at)
		SELECT 520, encode(sha256(n::text::bytea), 'hex'), 'active', now() FROM generate_series(1, 8) n`)
	e.exec(`UPDATE subscription_device_policy SET shared_until = now()`)
	e.must(e.svc.ProcessDevices(e.ctx, time.Now().UTC()))
	if n := e.text(`SELECT count(*)::text FROM subscription_devices WHERE status = 'active'`); n != "8" {
		t.Fatalf("active %s", n)
	}
}

func TestRotationDisconnectsEveryone(t *testing.T) {
	e := newDeviceEnv(t)
	const id = 530
	e.buy(id, 30, "p", nil)
	e.connect(id, 1)
	old := e.text(`SELECT token FROM subscription_tokens WHERE telegram_id = $1`, id)
	e.must(e.svc.HandleRotateToken(e.ctx, &kafkacontracts.RotateTokenCommand{CommandID: "c", TelegramID: id}))
	if now := e.text(`SELECT token FROM subscription_tokens WHERE telegram_id = $1`, id); now == old {
		t.Fatal("the link is the same")
	}
	if v := e.view(id); len(v.Active) != 0 {
		t.Fatalf("a device keeps its key after the link was reissued: %+v", v.Active)
	}
	if n := len(e.events("subscription.devices_changed", id)); n != 1 {
		t.Fatalf("events %d", n)
	}

	// В льготном периоде доступ есть — значит, и ссылку можно сменить.
	e.exec(`UPDATE user_subscriptions SET status = 'grace', expires_at = now() - interval '1 day', grace_until = now() + interval '2 days' WHERE telegram_id = $1`, id)
	before := e.text(`SELECT token FROM subscription_tokens WHERE telegram_id = $1`, id)
	e.must(e.svc.HandleRotateToken(e.ctx, &kafkacontracts.RotateTokenCommand{CommandID: "c2", TelegramID: id}))
	if e.text(`SELECT token FROM subscription_tokens WHERE telegram_id = $1`, id) == before {
		t.Fatal("grace period: the link was not reissued")
	}
}

// События биллинга, опоздавшие относительно оплаты, оплаченный срок не трогают.
func TestLateBillingEventsDoNotCutPaidTime(t *testing.T) {
	e := newDeviceEnv(t)
	const id = 540
	e.buy(id, 30, "p1", nil)
	revision := e.text(`SELECT access_rev::text FROM user_subscriptions WHERE telegram_id = $1`, id)

	e.must(e.svc.HandleBillingGraceStarted(e.ctx, &kafkacontracts.BillingGraceStartedEvent{TelegramID: id, GraceUntil: time.Now().Add(72 * time.Hour), StartedAt: time.Now().Add(-time.Minute)}))
	e.must(e.svc.HandleBillingAccessExpired(e.ctx, &kafkacontracts.BillingAccessExpiredEvent{TelegramID: id, Reason: "grace_period_expired", ExpiredAt: time.Now()}))
	if st := e.text(`SELECT status || '/' || access_rev FROM user_subscriptions WHERE telegram_id = $1`, id); st != "active/"+revision || !about(e.daysLeft(id), 30) {
		t.Fatalf("paid time was cut: %s, %.2f days", st, e.daysLeft(id))
	}
	if n := len(e.events("subscription.grace_started", id)) + len(e.events("subscription.suspended", id)); n != 0 {
		t.Fatalf("events for the nodes: %d", n)
	}

	// Обычный порядок работает: срок вышел → льготный период → закрытие.
	e.exec(`UPDATE user_subscriptions SET expires_at = now() - interval '1 hour', auto_renew_enabled = true WHERE telegram_id = $1`, id)
	e.must(e.svc.HandleBillingGraceStarted(e.ctx, &kafkacontracts.BillingGraceStartedEvent{TelegramID: id, GraceUntil: time.Now().Add(72 * time.Hour)}))
	if st := e.text(`SELECT status FROM user_subscriptions WHERE telegram_id = $1`, id); st != "grace" {
		t.Fatalf("status %s", st)
	}
	e.must(e.svc.HandleBillingAccessExpired(e.ctx, &kafkacontracts.BillingAccessExpiredEvent{TelegramID: id, Reason: "grace_period_expired", ExpiredAt: time.Now()}))
	if st := e.text(`SELECT status FROM user_subscriptions WHERE telegram_id = $1`, id); st != "expired" {
		t.Fatalf("status %s", st)
	}
	if n := len(e.events("subscription.suspended", id)); n != 1 {
		t.Fatalf("suspended events %d", n)
	}
}

func (e *deviceEnv) invite(friend, referrer int64) bool {
	e.t.Helper()
	code, err := e.svc.repo.EnsureReferralCode(e.ctx, referrer)
	e.must(err)
	_, ok, err := e.svc.repo.AttributeReferral(e.ctx, friend, code)
	e.must(err)
	return ok
}

func (e *deviceEnv) converted(friend int64) bool {
	e.t.Helper()
	return e.text(`SELECT COALESCE((SELECT status FROM referrals WHERE referee_telegram_id = $1), 'none')`, friend) == "converted"
}

func TestReferralCountsOnlyNewPayingFriends(t *testing.T) {
	e := newDeviceEnv(t)
	const me = 550
	e.buy(me, 30, "me", nil)

	if !e.invite(551, me) {
		t.Fatal("a new friend was not accepted")
	}
	e.buy(551, 30, "f1", nil)
	if !e.converted(551) {
		t.Fatal("the first payment of a friend must count")
	}
	e.buy(551, 30, "f2", nil)

	// Тот, кто уже платил, пришёл сам.
	e.buy(552, 30, "old", nil)
	if e.invite(552, me) {
		t.Error("a paying user was accepted as an invited friend")
	}
	// Платил до появления журнала начислений: видно по заказу.
	if !e.invite(553, me) {
		t.Fatal("invite")
	}
	e.exec(`INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key, payment_id)
		VALUES ('legacy', 553, 'subscription_purchase', 'succeeded', 89, 'RUB', 'legacy', 'legacy')`)
	e.buy(553, 30, "f3", nil)
	if e.converted(553) {
		t.Error("a second payment was counted")
	}
	// Взаимные приглашения.
	if e.invite(me, 551) {
		t.Error("friends invited each other")
	}

	counted := func() int {
		n, err := referrals.CountedTx(e.ctx, e.pool, me)
		e.must(err)
		return n
	}
	if n := counted(); n != 1 {
		t.Fatalf("counted %d", n)
	}
	// «Друг» с телефоном пригласившего.
	e.connect(me, 1)
	e.connect(551, 1)
	if n := counted(); n != 0 {
		t.Fatalf("the same phone was counted as a friend: %d", n)
	}
	e.must(e.svc.HandleReferralRedeem(e.ctx, &kafkacontracts.ReferralRedeemCommand{TelegramID: me}))
	if !about(e.daysLeft(me), 30) {
		t.Fatalf("a month for oneself: %.2f days", e.daysLeft(me))
	}
}

// Месяц за друга в льготном периоде не сгорает, виден в журнале и не продлевает
// места сверх тарифа.
func TestReferralMonthInGraceAndPlaces(t *testing.T) {
	e := newDeviceEnv(t)
	const me = 560
	e.buy(me, 30, "me", nil)
	e.buyPlace(me, "place", e.view(me).Add.Order())
	e.invite(561, me)
	e.buy(561, 30, "friend", nil)
	e.exec(`UPDATE user_subscriptions SET status = 'grace', expires_at = now() - interval '1 day', grace_until = now() + interval '2 days' WHERE telegram_id = $1`, me)
	e.exec(`UPDATE subscription_device_places SET paid_until = now() + interval '5 days' WHERE account_id = $1`, me)

	e.must(e.svc.HandleReferralRedeem(e.ctx, &kafkacontracts.ReferralRedeemCommand{TelegramID: me}))
	if st := e.text(`SELECT status || '/' || (grace_until IS NULL) FROM user_subscriptions WHERE telegram_id = $1`, me); st != "active/true" || !about(e.daysLeft(me), 30) {
		t.Fatalf("%s, %.2f days", st, e.daysLeft(me))
	}
	if g := e.text(`SELECT source || '/' || duration_days || '/' || (effective_until = (SELECT expires_at FROM user_subscriptions WHERE telegram_id = $1))
		FROM subscription_grants WHERE telegram_id = $1 AND source = 'referral'`, me); g != "referral/30/true" {
		t.Fatalf("ledger %s", g)
	}
	if m := e.lastMessage(me); !strings.Contains(m, "сверх тарифа (1) оплачены до") {
		t.Fatalf("message %q", m)
	}
	v := e.view(me)
	if v.Extend.Empty() || v.Extend.Minor != 29_00 || len(v.Places) != 1 {
		t.Fatalf("the owner can extend the place: %+v", v.Extend)
	}
	e.buyPlace(me, "extend", v.Extend.Order())
	if v = e.view(me); !v.Places[0].PaidUntil.Equal(v.Sub.ExpiresAt) || !v.Extend.Empty() {
		t.Fatalf("after the extension: %+v", v)
	}
	// Повторно за того же друга — нечего.
	e.must(e.svc.HandleReferralRedeem(e.ctx, &kafkacontracts.ReferralRedeemCommand{TelegramID: me}))
	if !about(e.daysLeft(me), 30) {
		t.Fatalf("the month was given twice: %.2f", e.daysLeft(me))
	}
}

// Сбой реферальной части не стоит человеку оплаченной подписки.
func TestReferralFailureDoesNotLoseThePayment(t *testing.T) {
	e := newDeviceEnv(t)
	e.exec(`INSERT INTO telegram_users (telegram_id) VALUES (571), (572)`)
	e.exec(`INSERT INTO referrals (referee_telegram_id, referrer_telegram_id) VALUES (571, 572)`)
	e.exec(`ALTER TABLE referrals ADD CONSTRAINT broken CHECK (status <> 'converted') NOT VALID`)
	e.buy(571, 30, "p", nil)
	if !about(e.daysLeft(571), 30) {
		t.Fatalf("the paid period was lost: %.2f days", e.daysLeft(571))
	}
	if n := len(e.events("subscription.activated", 571)); n != 1 {
		t.Fatalf("activations %d", n)
	}
}
