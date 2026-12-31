//go:build integration

package devices

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fixture struct {
	t    *testing.T
	pool *pgxpool.Pool
	ctx  context.Context
}

func setup(t *testing.T) *fixture {
	return &fixture{t: t, pool: testdb.New(t), ctx: context.Background()}
}

func (f *fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.ctx, sql, args...); err != nil {
		f.t.Fatalf("%s: %v", sql, err)
	}
}

func (f *fixture) count(sql string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, sql, args...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

// user заводит аккаунт с подпиской на days дней.
func (f *fixture) user(id int64, status string, days int) {
	f.t.Helper()
	f.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, id)
	f.exec(`INSERT INTO user_subscriptions (telegram_id, status, expires_at, access_rev) VALUES ($1, $2, now() + make_interval(days => $3), 1)`, id, status, days)
}

func (f *fixture) tx(fn func(tx pgx.Tx) error) error {
	tx, err := f.pool.Begin(f.ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(f.ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(f.ctx)
}

func phone(n int) Identity {
	return IdentityFromRequest(http.Header{
		"X-Hwid": {fmt.Sprintf("device-number-%04d", n)}, "User-Agent": {"Happ/3.18.3/Android"},
		"X-Device-Os": {"Android"}, "X-Ver-Os": {"15"}, "X-Device-Model": {fmt.Sprintf("Phone %d", n)},
	})
}

func (f *fixture) admit(account int64, id Identity) Admission {
	f.t.Helper()
	var a Admission
	if err := f.tx(func(tx pgx.Tx) (err error) {
		a, err = AdmitTx(f.ctx, tx, account, id, true, time.Now().UTC())
		return err
	}); err != nil {
		f.t.Fatal(err)
	}
	return a
}

func (f *fixture) want(account int64, n int, verdict Verdict) Admission {
	f.t.Helper()
	a := f.admit(account, phone(n))
	if a.Verdict != verdict {
		f.t.Fatalf("device %d: %q, want %q (%+v)", n, a.Verdict, verdict, a)
	}
	return a
}

func (f *fixture) disconnect(account, device int64) error {
	return f.tx(func(tx pgx.Tx) error {
		_, err := DisconnectTx(f.ctx, tx, account, device, ActorBot, time.Now().UTC())
		return err
	})
}

func (f *fixture) view(account int64) *View {
	f.t.Helper()
	v, err := Load(f.ctx, f.pool, price, account, time.Now().UTC())
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func TestFiveDevicesAndReplacement(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	for n := 1; n <= 5; n++ {
		if a := f.want(1, n, VerdictActive); !a.Added || a.Active != n || a.Limit != 5 {
			t.Fatalf("device %d: %+v", n, a)
		}
	}
	if a := f.want(1, 1, VerdictActive); a.Added || a.Active != 5 {
		t.Fatalf("the same device must not take a second place: %+v", a)
	}
	sixth := f.want(1, 6, VerdictLimit)
	if !sixth.Notify {
		t.Error("the owner must learn that a device did not fit")
	}
	if f.want(1, 6, VerdictLimit).Notify || f.want(1, 7, VerdictLimit).Notify {
		t.Error("the owner is told once a day, not on every request")
	}

	v := f.view(1)
	if len(v.Active) != 5 || len(v.Waiting) != 2 || v.Free() != 0 || v.Active[0].Name() != "Phone 1" || v.Active[0].Details() != "Android 15 · Happ 3.18.3" {
		t.Fatalf("view: %d active, %d waiting, first %q %q", len(v.Active), len(v.Waiting), v.Active[0].Name(), v.Active[0].Details())
	}

	// Отключённое устройство само не возвращается, а место занимает другое.
	second := v.Active[1].ID
	if err := f.disconnect(1, second); err != nil {
		t.Fatal(err)
	}
	f.want(1, 2, VerdictBlocked)
	if a := f.want(1, 6, VerdictActive); !a.Added {
		t.Fatalf("the freed place was not given: %+v", a)
	}
	f.want(1, 2, VerdictBlocked)
	if err := f.disconnect(1, second); !errors.Is(err, ErrState) {
		t.Errorf("second press: %v", err)
	}

	restore := func(device int64) error {
		return f.tx(func(tx pgx.Tx) error {
			_, err := RestoreTx(f.ctx, tx, 1, device, ActorBot, time.Now().UTC())
			return err
		})
	}
	if err := restore(second); !errors.Is(err, ErrNoFreePlace) {
		t.Errorf("restore without a place: %v", err)
	}
	if err := f.disconnect(1, v.Active[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := restore(second); err != nil {
		t.Fatal(err)
	}
	f.want(1, 2, VerdictActive)
	f.want(1, 7, VerdictLimit)
}

func TestForeignDevicesAreOutOfReach(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	f.user(2, "active", 30)
	a := f.want(1, 1, VerdictActive)
	if err := f.disconnect(2, a.Device.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("another account disconnected the device: %v", err)
	}
	if err := f.tx(func(tx pgx.Tx) error {
		_, err := RestoreTx(f.ctx, tx, 2, a.Device.ID, ActorSite, time.Now().UTC())
		return err
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("another account restored the device: %v", err)
	}
	f.want(1, 1, VerdictActive)
}

// Двадцать телефонов приходят одновременно: мест ровно пять.
func TestConcurrentDevicesNeverExceedTheLimit(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	var wg sync.WaitGroup
	verdicts := make([]Verdict, 40)
	for i := range verdicts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = f.tx(func(tx pgx.Tx) error {
				// Каждый телефон приходит дважды сразу.
				a, err := AdmitTx(f.ctx, tx, 1, phone(i/2), true, time.Now().UTC())
				verdicts[i] = a.Verdict
				return err
			})
		}()
	}
	wg.Wait()
	got := f.count(`SELECT count(*) FROM subscription_devices WHERE account_id = 1 AND status = 'active'`)
	rows := f.count(`SELECT count(*) FROM subscription_devices WHERE account_id = 1`)
	if got != 5 || rows != 20 {
		t.Fatalf("active %d, rows %d", got, rows)
	}
	for i := range verdicts {
		if verdicts[i] == "" || verdicts[i] != verdicts[i^1] {
			t.Errorf("one phone got two answers: %q and %q", verdicts[i], verdicts[i^1])
		}
	}
}

func TestInventedDevicesDoNotFillTheDatabase(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	for n := 1; n <= 60; n++ {
		f.admit(1, phone(n))
	}
	if rows := f.count(`SELECT count(*) FROM subscription_devices WHERE account_id = 1`); rows != Included+waitingRows {
		t.Fatalf("rows %d", rows)
	}
	if a := f.want(1, 61, VerdictLimit); a.Device != nil {
		t.Error("the device must not be remembered")
	}
}

func TestCarouselIsLimited(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	for n := range disconnectsPerDay {
		a := f.want(1, n, VerdictActive)
		if err := f.disconnect(1, a.Device.ID); err != nil {
			t.Fatal(err)
		}
	}
	a := f.want(1, 99, VerdictActive)
	if err := f.disconnect(1, a.Device.ID); !errors.Is(err, ErrTooOften) {
		t.Fatalf("eleventh disconnect: %v", err)
	}
	f.exec(`UPDATE subscription_device_log SET at = at - interval '25 hours'`)
	a = f.want(1, 100, VerdictActive)
	if err := f.disconnect(1, a.Device.ID); err != nil {
		t.Fatalf("next day: %v", err)
	}
}

func order(until time.Time, items ...kafkacontracts.PlaceItem) *kafkacontracts.PlacesOrder {
	return &kafkacontracts.PlacesOrder{Items: items, Until: until}
}

func TestPaidPlaceLivesUntilItsDate(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 20)
	for n := 1; n <= 5; n++ {
		f.want(1, n, VerdictActive)
	}
	v := f.view(1)
	if v.AddRefusal != "" || v.Add.Minor != 29_00 {
		t.Fatalf("add: %+v %q", v.Add, v.AddRefusal)
	}
	pay := func(id string, o *kafkacontracts.PlacesOrder) (applied bool) {
		t.Helper()
		if err := f.tx(func(tx pgx.Tx) (err error) {
			applied, err = ApplyPlacesTx(f.ctx, tx, 1, o, id, time.Now().UTC())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return applied
	}
	if !pay("p1", v.Add.Order()) || pay("p1", v.Add.Order()) {
		t.Fatal("one payment gives one place")
	}
	if a := f.want(1, 6, VerdictActive); a.Limit != 6 {
		t.Fatalf("limit after the purchase: %+v", a)
	}
	f.want(1, 7, VerdictLimit)

	// «Удалить из подписки»: место доживает, но в следующую оплату не входит.
	v = f.view(1)
	if v.Renewing() != 1 || v.Plan(price, 30).Minor != 29_00 {
		t.Fatalf("renewing %d, plan %+v", v.Renewing(), v.Plan(price, 30))
	}
	drop := func() error {
		return f.tx(func(tx pgx.Tx) error {
			_, err := DropPlaceTx(f.ctx, tx, 1, ActorSite, time.Now().UTC())
			return err
		})
	}
	if err := drop(); err != nil {
		t.Fatal(err)
	}
	if err := drop(); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("nothing left to drop: %v", err)
	}
	v = f.view(1)
	if v.Limit != 6 || v.Renewing() != 0 || v.Leaving() != 1 || !v.Plan(price, 30).Empty() {
		t.Fatalf("after drop: %+v", v)
	}
	if err := f.tx(func(tx pgx.Tx) error {
		_, err := KeepPlaceTx(f.ctx, tx, 1, ActorSite, time.Now().UTC())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if v = f.view(1); v.Renewing() != 1 {
		t.Fatalf("after undo: %d", v.Renewing())
	}

	// Срок места вышел: без доступа остаётся добавленное последним.
	f.exec(`UPDATE subscription_device_places SET paid_until = now() - interval '1 minute'`)
	over, err := OverLimit(f.ctx, f.pool, time.Now().UTC(), 100)
	if err != nil || len(over) != 1 || over[0] != 1 {
		t.Fatalf("over the limit: %v %v", over, err)
	}
	var out []*Device
	if err := f.tx(func(tx pgx.Tx) (err error) {
		out, err = EnforceTx(f.ctx, tx, 1, time.Now().UTC())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Name() != "Phone 6" || out[0].Reason != ReasonDisplaced {
		t.Fatalf("displaced: %+v", out)
	}
	f.want(1, 6, VerdictLimit)
	f.want(1, 1, VerdictActive)

	// Истёкшее место «Добавить» восстанавливает, а не дублирует.
	v = f.view(1)
	if v.Add.Charges[0].PlaceID == 0 {
		t.Fatalf("the lapsed place must be restored: %+v", v.Add)
	}
	pay("p2", v.Add.Order())
	if n := f.count(`SELECT count(*) FROM subscription_device_places`); n != 1 {
		t.Fatalf("places %d", n)
	}
	f.want(1, 6, VerdictActive)
}

// Дешёвый счёт за место, оплаченный после покупки года, не даёт места на год.
func TestOldInvoiceDoesNotGrowWithTheSubscription(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	v := f.view(1)
	cheap := v.Add.Order()
	f.exec(`UPDATE user_subscriptions SET expires_at = expires_at + interval '360 days'`)
	if err := f.tx(func(tx pgx.Tx) error {
		_, err := ApplyPlacesTx(f.ctx, tx, 1, cheap, "p1", time.Now().UTC())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	v = f.view(1)
	if left := v.Places[0].PaidUntil.Sub(v.Now); left > 30*day {
		t.Fatalf("the place lives %v", left)
	}
	// Продлить его до конца подписки можно за полную цену.
	if v.Extend.Empty() || v.Extend.Minor != 348_00 {
		t.Fatalf("extend: %+v", v.Extend)
	}

	// То же с тарифом: счёт на 30 дней с местом оплачен после счёта на год.
	plan := v.Plan(price, 30).Order()
	end := v.Sub.ExpiresAt.Add(390 * day)
	if err := f.tx(func(tx pgx.Tx) error { return ApplyPlanTx(f.ctx, tx, 1, plan, "p2", end, v.Now) }); err != nil {
		t.Fatal(err)
	}
	paid := time.Duration(plan.Items[0].Days) * day
	if got := f.view(1).Places[0].PaidUntil.Sub(v.Places[0].PaidUntil); got > paid+day {
		t.Fatalf("paid for %v, got %v", paid, got)
	}
}

func TestFreeDaysMoveOnlyFullyPaidPlaces(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 10)
	f.exec(`INSERT INTO subscription_device_places (id, account_id, paid_until, renew, created_payment_id) VALUES
		(101, 1, now() + interval '10 days', true, 'a'), (102, 1, now() + interval '4 days', true, 'b'), (103, 1, now() - interval '1 day', true, 'c')`)
	sub, err := LoadSubscription(f.ctx, f.pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.tx(func(tx pgx.Tx) error { return FollowTx(f.ctx, tx, 1, sub.ExpiresAt, sub.ExpiresAt.Add(7*day)) }); err != nil {
		t.Fatal(err)
	}
	if n := f.count(`SELECT count(*) FROM subscription_device_places WHERE paid_until > now() + interval '16 days'`); n != 1 {
		t.Fatalf("moved %d places", n)
	}
}

func TestTrialIsOnePerDevice(t *testing.T) {
	f := setup(t)
	trial := func(id int64) {
		f.user(id, "trial", 7)
		f.exec(`INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until, granted_at)
			VALUES ($1, 'trial', 'trial', 7, now(), now() + interval '7 days', clock_timestamp())`, id)
	}
	trial(1)
	f.want(1, 1, VerdictActive)
	trial(2)
	f.want(2, 1, VerdictTrialUsed)
	f.want(2, 2, VerdictActive)

	// Купил подписку — устройство подключается.
	f.exec(`UPDATE user_subscriptions SET status = 'active' WHERE telegram_id = 2`)
	f.want(2, 1, VerdictActive)

	// Пробный период, начатый до учёта устройств, не трогаем.
	trial(3)
	f.exec(`UPDATE subscription_grants SET granted_at = granted_at - interval '1 day' WHERE telegram_id = 3`)
	f.want(3, 1, VerdictActive)
}

func TestSharedKeyTransition(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 90)
	f.user(2, "active", 90)
	now := time.Now().UTC()
	if err := f.tx(func(tx pgx.Tx) error { _, err := EnsureSharedTx(f.ctx, tx, 1, now); return err }); err != nil {
		t.Fatal(err)
	}
	if a := f.admit(1, Identity{App: "Streisand"}); a.Verdict != VerdictShared || a.Device == nil {
		t.Fatalf("the old key must keep working: %+v", a)
	}
	if a := f.admit(2, Identity{App: "Streisand"}); a.Verdict != VerdictNoID {
		t.Fatalf("a new account never had the old key: %+v", a)
	}
	for n := 1; n <= 5; n++ {
		f.want(1, n, VerdictActive) // общий ключ места не занимает
	}
	if v := f.view(1); v.Shared == nil || len(v.Active) != 5 {
		t.Fatalf("view: %+v", v)
	}

	notices := func(days int) (ids []int64) {
		t.Helper()
		if err := f.tx(func(tx pgx.Tx) (err error) {
			ids, err = SharedNoticesTx(f.ctx, tx, time.Now().UTC(), days, 100)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	if got := notices(7); len(got) != 0 {
		t.Fatalf("too early: %v", got)
	}
	f.exec(`UPDATE subscription_device_policy SET shared_until = now() + interval '6 days'`)
	if got := notices(7); len(got) != 0 {
		t.Fatalf("nobody uses the key: %v", got)
	}
	f.exec(`UPDATE subscription_devices SET last_traffic_at = now() WHERE kind = 'shared'`)
	if got := notices(7); len(got) != 1 || got[0] != 1 {
		t.Fatalf("notice: %v", got)
	}
	if got := notices(7); len(got) != 0 {
		t.Fatalf("the notice is repeated: %v", got)
	}

	retire := func() (ids []int64) {
		t.Helper()
		if err := f.tx(func(tx pgx.Tx) (err error) {
			ids, err = RetireSharedTx(f.ctx, tx, time.Now().UTC(), 100)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	if got := retire(); len(got) != 0 {
		t.Fatalf("retired too early: %v", got)
	}
	f.exec(`UPDATE subscription_device_policy SET shared_until = now() - interval '1 second'`)
	if a := f.admit(1, Identity{}); a.Verdict != VerdictNoID {
		t.Fatalf("after the deadline: %+v", a)
	}
	if got := retire(); len(got) != 1 {
		t.Fatalf("retire: %v", got)
	}
	if v := f.view(1); v.Shared != nil {
		t.Error("the retired key is still shown")
	}

	// Аварийный рубильник возвращает прежнее поведение.
	if err := f.tx(func(tx pgx.Tx) error {
		a, err := AdmitTx(f.ctx, tx, 2, Identity{}, false, time.Now().UTC())
		if err == nil && a.Verdict != VerdictShared {
			t.Errorf("switch off: %+v", a)
		}
		if err == nil {
			for n := 1; n <= 9; n++ {
				if a, err = AdmitTx(f.ctx, tx, 2, phone(200+n), false, time.Now().UTC()); err != nil || a.Verdict != VerdictActive {
					t.Errorf("switch off, device %d: %+v %v", n, a, err)
				}
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestResetAfterLinkRotation(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	if err := f.tx(func(tx pgx.Tx) error { _, err := EnsureSharedTx(f.ctx, tx, 1, time.Now().UTC()); return err }); err != nil {
		t.Fatal(err)
	}
	a := f.want(1, 1, VerdictActive)
	f.want(1, 2, VerdictActive)
	if err := f.disconnect(1, a.Device.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.tx(func(tx pgx.Tx) error { return ResetTx(f.ctx, tx, 1, ActorSite, time.Now().UTC()) }); err != nil {
		t.Fatal(err)
	}
	if v := f.view(1); len(v.Active) != 0 || len(v.Waiting) != 1 || len(v.Blocked) != 1 || v.Shared != nil {
		t.Fatalf("after rotation: %+v", v)
	}
	if a := f.admit(1, Identity{}); a.Verdict != VerdictNoID {
		t.Errorf("the old key survived the rotation: %+v", a)
	}
	f.want(1, 2, VerdictActive)
	f.want(1, 1, VerdictBlocked)
}

func TestCleanupKeepsHistory(t *testing.T) {
	f := setup(t)
	f.user(1, "active", 30)
	for n := 1; n <= 7; n++ {
		f.admit(1, phone(n))
	}
	f.exec(`UPDATE subscription_devices SET last_seen_at = now() - interval '8 days'`)
	f.exec(`INSERT INTO subscription_device_log (account_id, action, actor, at) VALUES (1, 'connected', 'app', now() - interval '200 days')`)
	if err := f.tx(func(tx pgx.Tx) error { return CleanupTx(f.ctx, tx, time.Now().UTC()) }); err != nil {
		t.Fatal(err)
	}
	if n := f.count(`SELECT count(*) FROM subscription_devices`); n != 5 {
		t.Errorf("devices left: %d", n)
	}
	if n := f.count(`SELECT count(*) FROM subscription_device_log WHERE at < now() - interval '180 days'`); n != 0 {
		t.Errorf("old log rows left: %d", n)
	}
}

// Миграцию можно накатить повторно: сроки перехода не сбиваются.
func TestMigrationIsIdempotent(t *testing.T) {
	f := setup(t)
	f.exec(`UPDATE subscription_device_policy SET shared_until = '2030-01-01'`)
	testdb.Apply(t, f.pool, "user-subscription-service", "")
	if n := f.count(`SELECT count(*) FROM subscription_device_policy WHERE shared_until = '2030-01-01'`); n != 1 {
		t.Error("the transition term was reset")
	}
}
