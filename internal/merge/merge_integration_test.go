//go:build integration

package merge

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/user_subscription"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Объединение двух аккаунтов с правами. Права появляются так же, как в жизни:
// командами и событиями user-subscription, а не правкой таблиц.
// ============================================================================

const tg = int64(7001) // аккаунт из бота

type env struct {
	t    *testing.T
	ctx  context.Context
	pool *pgxpool.Pool
	subs *user_subscription.Service
	web  int64 // аккаунт с сайта
}

func setup(t *testing.T) *env {
	pool := testdb.New(t)
	e := &env{t: t, ctx: context.Background(), pool: pool,
		subs: user_subscription.NewService(user_subscription.NewRepository(pool), "https://sub.test/sub/", "LT")}
	e.must(pgx.BeginFunc(e.ctx, pool, func(tx pgx.Tx) error {
		if _, _, err := accounts.LoginTelegramTx(e.ctx, tx, accounts.Profile{TelegramID: tg, Username: "anna"}); err != nil {
			return err
		}
		a, _, err := accounts.LoginEmailTx(e.ctx, tx, email)
		if err == nil {
			e.web = a.ID
		}
		return err
	}))
	return e
}

var email = accounts.Email{Address: "anna@example.com", Key: "anna@example.com"}

func (e *env) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) text(sql string, args ...any) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(e.ctx, `SELECT COALESCE((`+sql+`)::text, '')`, args...).Scan(&s); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return s
}

func (e *env) trial(id int64) {
	e.t.Helper()
	e.must(e.subs.HandleStartTrial(e.ctx, &kafkacontracts.StartTrialCommand{TelegramID: id}))
}

func (e *env) pay(id int64, days int, payment string) error {
	return e.subs.HandleBillingPaymentSucceeded(e.ctx, &kafkacontracts.BillingPaymentSucceededEvent{
		Type: kafkacontracts.BillingEventPaymentSucceeded, CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription,
		TelegramID: id, PlanCode: kafkacontracts.PlanCodeMonthly, DurationDays: days,
		OrderID: "o-" + payment, PaymentID: payment, AmountValue: "89.00", Currency: "RUB", PaidAt: time.Now(),
	})
}

func (e *env) bonus(id int64, days int, campaign string) {
	e.t.Helper()
	e.must(e.subs.HandleGrantBonus(e.ctx, &kafkacontracts.GrantBonusCommand{TelegramID: id, Days: days, Campaign: campaign, Message: "бонус"}))
}

func (e *env) daysLeft(id int64) float64 {
	e.t.Helper()
	var d float64
	e.must(e.pool.QueryRow(e.ctx, `SELECT COALESCE(extract(epoch FROM expires_at - now()) / 86400, 0) FROM user_subscriptions WHERE telegram_id = $1`, id).Scan(&d))
	return d
}

func about(got, want float64) bool { return got > want-0.02 && got < want+0.02 }

func (e *env) connect(id int64, phone int) devices.Verdict {
	e.t.Helper()
	var a devices.Admission
	e.must(pgx.BeginFunc(e.ctx, e.pool, func(tx pgx.Tx) (err error) {
		a, err = devices.AdmitTx(e.ctx, tx, id, devices.IdentityFromRequest(http.Header{
			"X-Hwid": {fmt.Sprintf("device-number-%d", phone)}, "X-Device-Model": {fmt.Sprintf("Phone %d", phone)}, "User-Agent": {"Happ/3.18.3"},
		}), true, time.Now().UTC())
		return err
	}))
	return a.Verdict
}

// link — человек в аккаунте на сайте подтвердил Telegram.
func (e *env) link() accounts.LinkResult {
	e.t.Helper()
	res, err := accounts.LinkTelegram(e.ctx, e.pool, e.web, accounts.Profile{TelegramID: tg, Username: "anna"}, Accounts)
	e.must(err)
	return res
}

func (e *env) merged() *accounts.Merged {
	e.t.Helper()
	res := e.link()
	if res.Outcome != accounts.OutcomeMerged || res.Merge == nil || res.AccountID != res.Merge.To {
		e.t.Fatalf("объединение: %+v", res)
	}
	// Оба входа ведут в оставшийся аккаунт.
	if got := e.text(`SELECT count(*) FROM accounts WHERE account_id = $1 AND telegram_id = $2 AND email_key = $3`, res.AccountID, tg, email.Key); got != "1" {
		e.t.Fatal("у оставшегося аккаунта не оба входа")
	}
	return res.Merge
}

// digest — всё, что относится к правам: по нему видно, что отказ ничего не
// изменил.
func (e *env) digest() string {
	return e.text(`SELECT (SELECT string_agg(s::text, '|' ORDER BY telegram_id) FROM user_subscriptions s)
		|| (SELECT string_agg(g::text, '|' ORDER BY id) FROM subscription_grants g)
		|| (SELECT string_agg(a::text, '|' ORDER BY account_id) FROM accounts a)
		|| COALESCE((SELECT string_agg(d::text, '|' ORDER BY id) FROM subscription_devices d), '')
		|| (SELECT count(*) FROM event_outbox)`)
}

func TestPaidBotAccountTakesTrialWebAccount(t *testing.T) {
	e := setup(t)
	e.trial(tg)
	e.must(e.pay(tg, 30, "p1"))
	e.trial(e.web)
	for i := 1; i <= 3; i++ {
		e.connect(tg, i)
	}
	e.connect(e.web, 3) // тот же телефон: второй пробный период он не получит
	e.connect(e.web, 4)
	tokens := e.text(`SELECT string_agg(token, ',' ORDER BY telegram_id) FROM subscription_tokens`)
	before := e.daysLeft(tg)

	m := e.merged()
	if m.To != tg || m.From != e.web || m.Added != 0 || m.TrialDropped < 6*24*time.Hour {
		t.Fatalf("итог: %+v", m)
	}
	if got := e.daysLeft(tg); !about(got, before) || m.Until == nil {
		t.Fatalf("срок платной подписки изменился: %.2f, было %.2f", got, before)
	}
	if got := e.text(`SELECT status || trial_used || current_plan_code FROM user_subscriptions WHERE telegram_id = $1`, tg); got != "activetrue"+string(kafkacontracts.PlanCodeMonthly) {
		t.Fatalf("подписка: %s", got)
	}
	if got := e.text(`SELECT status FROM user_subscriptions WHERE telegram_id = $1`, e.web); got != "none" {
		t.Fatalf("подписка поглощённого: %s", got)
	}
	// Три телефона бота и четвёртый с сайта; третий — один, хотя был в обоих.
	if got := e.text(`SELECT count(*) || '/' || count(*) FILTER (WHERE status = 'active') FROM subscription_devices WHERE account_id = $1`, tg); got != "4/4" {
		t.Fatalf("устройства: %s", got)
	}
	// Журнал полон: оба пробных периода и оплата.
	if got := e.text(`SELECT string_agg(source || ':' || business_key, ',' ORDER BY source, business_key) FROM subscription_grants WHERE telegram_id = $1`, tg); got !=
		fmt.Sprintf("paid:p1,trial:trial,trial:trial:merged:%d", e.web) {
		t.Fatalf("журнал: %s", got)
	}
	if got := e.text(`SELECT string_agg(token, ',' ORDER BY telegram_id) FROM subscription_tokens WHERE revoked_at IS NULL`); got != tokens {
		t.Fatal("одна из ссылок перестала действовать")
	}
	if got := e.text(`SELECT count(*) FROM event_outbox WHERE event_type = 'subscription.merged' AND message_key = $1`, fmt.Sprint(tg)); got != "1" {
		t.Fatalf("событий об объединении: %s", got)
	}
	if got := e.text(`SELECT payload->>'message' FROM event_outbox WHERE event_type = 'tg.notification' ORDER BY id DESC LIMIT 1`); !strings.Contains(got, "в одном аккаунте") || !strings.Contains(got, "один раз") {
		t.Fatalf("сообщение: %s", got)
	}
	if got := e.text(`SELECT count(*) FROM account_merges WHERE from_account_id = $1 AND to_account_id = $2 AND added = '0' AND trial_dropped > '6 days'`, e.web, tg); got != "1" {
		t.Fatal("нет записи в журнале объединений")
	}
	// Повтор безопасен.
	if res, err := accounts.LinkEmail(e.ctx, e.pool, tg, email, Accounts); err != nil || res.Outcome != accounts.OutcomeAlready {
		t.Fatalf("повтор: %+v %v", res, err)
	}
}

func TestPaidWebAccountTakesTrialBotAccount(t *testing.T) {
	e := setup(t)
	e.trial(tg)
	e.must(e.pay(e.web, 90, "p1")) // пробного периода на сайте не было
	e.connect(tg, 1)
	m := e.merged()
	if m.To != e.web || m.TrialDropped != 0 {
		t.Fatalf("итог: %+v", m)
	}
	// Пробный период один — его дни прибавились.
	if got := e.daysLeft(e.web); !about(got, 97) {
		t.Fatalf("срок %.2f, ожидалось 97", got)
	}
	if got := e.text(`SELECT status || trial_used FROM user_subscriptions WHERE telegram_id = $1`, e.web); got != "activetrue" {
		t.Fatalf("подписка: %s", got)
	}
	// Бот продолжает работать с тем же человеком.
	e.must(e.pay(tg, 30, "p2"))
	if got := e.daysLeft(e.web); !about(got, 127) {
		t.Fatalf("оплата из бота после объединения: %.2f", got)
	}
}

func TestBothPaidIsRefused(t *testing.T) {
	e := setup(t)
	e.must(e.pay(tg, 30, "p1"))
	e.must(e.pay(e.web, 30, "p2"))
	e.connect(tg, 1)
	before := e.digest()
	for range 2 {
		res := e.link()
		if res.Outcome != accounts.OutcomeConflict || res.Reason != RefusedBothPaid || res.ConflictID == 0 {
			t.Fatalf("%+v", res)
		}
	}
	if e.digest() != before {
		t.Fatal("отказ изменил аккаунты")
	}
	if got := e.text(`SELECT reason || attempts FROM account_link_conflicts`); got != "both_paid2" {
		t.Fatalf("запись о конфликте: %s", got)
	}

	// Оплаченный срок одного закончился — теперь можно, хотя у него ещё идут
	// бесплатные дни.
	e.exec(`UPDATE subscription_grants SET effective_from = effective_from - interval '31 days', effective_until = effective_until - interval '31 days' WHERE telegram_id = $1`, e.web)
	e.exec(`UPDATE user_subscriptions SET expires_at = expires_at - interval '31 days' WHERE telegram_id = $1`, e.web)
	e.bonus(e.web, 5, "ny")
	m := e.merged()
	if m.To != tg || !about(m.Added.Hours()/24, 5) || !about(e.daysLeft(tg), 35) {
		t.Fatalf("после окончания оплаты: %+v, срок %.2f", m, e.daysLeft(tg))
	}
	if got := e.text(`SELECT count(*) FROM account_link_conflicts WHERE resolved_at IS NULL`); got != "0" {
		t.Fatal("решённый конфликт не закрыт")
	}
}

// Деньги получены, но до подписки оплата ещё не дошла: аккаунт уже платный.
func TestPaymentOnItsWayCounts(t *testing.T) {
	order := func(e *env, id int64, payment string) {
		e.exec(`INSERT INTO payments (order_id, telegram_id, checkout_type, plan_code, duration_days, payment_id, status, amount_value, currency, idempotence_key, paid_at)
			VALUES ($1::text, $2, 'subscription_purchase', $3, 30, $4::text, 'succeeded', 89, 'RUB', $4::text, now())`,
			"o-"+payment, id, kafkacontracts.PlanCodeMonthly, payment)
	}
	t.Run("у обоих", func(t *testing.T) {
		e := setup(t)
		e.must(e.pay(tg, 30, "p1"))
		order(e, e.web, "p2")
		if res := e.link(); res.Reason != RefusedBothPaid {
			t.Fatalf("%+v", res)
		}
	})
	t.Run("у одного", func(t *testing.T) {
		e := setup(t)
		e.trial(tg)
		order(e, e.web, "p2")
		m := e.merged()
		if m.To != e.web || !about(e.daysLeft(e.web), 7) {
			t.Fatalf("%+v, срок %.2f", m, e.daysLeft(e.web))
		}
		e.must(e.pay(e.web, 30, "p2")) // событие дошло
		if got := e.daysLeft(e.web); !about(got, 37) {
			t.Fatalf("после оплаты: %.2f", got)
		}
	})
	t.Run("опоздала к поглощённому", func(t *testing.T) {
		e := setup(t)
		e.must(e.pay(tg, 30, "p1"))
		e.trial(e.web)
		e.merged()
		// Счёт открыли до объединения, а оплатили после.
		order(e, e.web, "late")
		e.must(e.pay(e.web, 30, "late"))
		// 30 оплаченных, 7 пробных (в боте их не было) и 30 поздних.
		if got := e.daysLeft(tg); !about(got, 67) {
			t.Fatalf("поздняя оплата потеряна: %.2f", got)
		}
	})
}

func TestTwoFreeAccounts(t *testing.T) {
	t.Run("два пробных — срок одного", func(t *testing.T) {
		e := setup(t)
		e.trial(tg)
		e.exec(`UPDATE user_subscriptions SET expires_at = expires_at - interval '3 days' WHERE telegram_id = $1`, tg)
		e.exec(`UPDATE subscription_grants SET effective_from = effective_from - interval '3 days', effective_until = effective_until - interval '3 days' WHERE telegram_id = $1`, tg)
		e.trial(e.web)
		m := e.merged()
		if m.To != e.web || m.Added != 0 || !about(e.daysLeft(e.web), 7) {
			t.Fatalf("%+v, срок %.2f", m, e.daysLeft(e.web))
		}
		if got := e.text(`SELECT status FROM user_subscriptions WHERE telegram_id = $1`, e.web); got != "trial" {
			t.Fatalf("статус %s", got)
		}
	})
	t.Run("бонусные дни складываются, пробные — нет", func(t *testing.T) {
		e := setup(t)
		e.trial(tg)
		e.bonus(tg, 10, "autumn") // 7 пробных + 10 бонусных
		e.trial(e.web)
		e.bonus(e.web, 3, "autumn") // 7 + 3, та же кампания
		m := e.merged()
		if m.To != tg || !about(m.Added.Hours()/24, 3) || !about(e.daysLeft(tg), 20) {
			t.Fatalf("%+v, срок %.2f, ожидалось 20", m, e.daysLeft(tg))
		}
		// Ту же кампанию второй раз не получить.
		e.bonus(tg, 10, "autumn")
		if got := e.daysLeft(tg); !about(got, 20) {
			t.Fatalf("кампания начислена повторно: %.2f", got)
		}
	})
	t.Run("устройство первого пробного периода второй не получает", func(t *testing.T) {
		e := setup(t)
		e.exec(`UPDATE subscription_device_policy SET started_at = now() - interval '30 days'`)
		e.trial(tg)
		e.connect(tg, 1)
		// Пробный период в боте закончился две недели назад.
		e.exec(`UPDATE subscription_grants SET granted_at = granted_at - interval '14 days', effective_from = effective_from - interval '14 days', effective_until = effective_until - interval '14 days'`)
		e.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = expires_at - interval '14 days'`)
		e.exec(`UPDATE subscription_devices SET added_at = added_at - interval '14 days'`)
		e.trial(e.web)
		if v := e.connect(e.web, 1); v != devices.VerdictTrialUsed {
			t.Fatalf("до объединения: %s", v)
		}
		if v := e.connect(e.web, 2); v != devices.VerdictActive {
			t.Fatalf("новый телефон: %s", v)
		}
		if m := e.merged(); m.To != e.web {
			t.Fatalf("%+v", m)
		}
		if v := e.connect(e.web, 1); v != devices.VerdictTrialUsed {
			t.Fatalf("объединение дало телефону второй пробный период: %s", v)
		}
		if v := e.connect(e.web, 2); v != devices.VerdictActive {
			t.Fatalf("новый телефон после объединения: %s", v)
		}
		e.must(e.pay(e.web, 30, "p1"))
		if v := e.connect(e.web, 1); v != devices.VerdictActive {
			t.Fatalf("после оплаты телефон не пускают: %s", v)
		}
	})
}

func TestGrace(t *testing.T) {
	grace := func(e *env) {
		e.must(e.pay(tg, 30, "p1"))
		e.exec(`UPDATE user_subscriptions SET status = 'grace', expires_at = now() - interval '1 hour', grace_until = now() + interval '2 days' WHERE telegram_id = $1`, tg)
	}
	e := setup(t)
	grace(e)
	e.trial(e.web)
	if res := e.link(); res.Outcome != accounts.OutcomeConflict || res.Reason != RefusedGrace {
		t.Fatalf("бесплатные дни поверх льготных: %+v", res)
	}
	// Складывать нечего — объединяем, льготный срок цел.
	e.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now() - interval '1 hour' WHERE telegram_id = $1`, e.web)
	m := e.merged()
	if m.To != tg || e.text(`SELECT status || (grace_until > now()) FROM user_subscriptions WHERE telegram_id = $1`, tg) != "gracetrue" {
		t.Fatalf("%+v", m)
	}
}

// Живое автосписание — тоже платная подписка, и после прибавления дней карта
// списывается позже.
func TestRecurringProfileFollows(t *testing.T) {
	e := setup(t)
	e.must(e.pay(tg, 30, "p1"))
	e.exec(`INSERT INTO billing_recurring_profiles (telegram_id, plan_code, duration_days, amount_value, auto_renew_enabled, status, next_charge_at)
		SELECT telegram_id, $2, 30, 89, true, 'active', expires_at FROM user_subscriptions WHERE telegram_id = $1`, tg, kafkacontracts.PlanCodeMonthly)
	e.trial(e.web)
	e.merged()
	if got := e.text(`SELECT abs(extract(epoch FROM p.next_charge_at - s.expires_at)) < 1 FROM billing_recurring_profiles p JOIN user_subscriptions s USING (telegram_id) WHERE telegram_id = $1`, tg); got != "true" {
		t.Fatal("карту спишут раньше, чем закончатся прибавленные дни")
	}
}

func TestDevicesFitAfterMerge(t *testing.T) {
	e := setup(t)
	e.must(e.pay(tg, 30, "p1"))
	for i := 1; i <= 4; i++ {
		e.connect(tg, i)
	}
	e.trial(e.web)
	for i := 11; i <= 14; i++ {
		e.connect(e.web, i)
	}
	// Чем больше номер, тем позже телефоном пользовались; третий отключён
	// владельцем.
	e.exec(`UPDATE subscription_devices SET last_seen_at = now() - make_interval(hours => 100 - substring(model FROM '\d+')::int)`)
	e.exec(`UPDATE subscription_devices SET status = 'blocked' WHERE model = 'Phone 3'`)
	m := e.merged()
	if m.Devices != 4 || len(m.Displaced) != 2 {
		t.Fatalf("%+v", m)
	}
	if got := e.text(`SELECT string_agg(substring(model FROM '\d+'), ',' ORDER BY id) FROM subscription_devices WHERE status = 'active' AND account_id = $1`, tg); got != "4,11,12,13,14" {
		t.Fatalf("остались: %s", got)
	}
	if got := e.text(`SELECT status FROM subscription_devices WHERE model = 'Phone 3'`); got != "blocked" {
		t.Fatalf("отключённое владельцем: %s", got)
	}
}

func TestReferralsAfterMerge(t *testing.T) {
	e := setup(t)
	const friend, mentor = int64(8001), int64(8002)
	for _, id := range []int64{friend, mentor} {
		e.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, id)
	}
	e.trial(tg)
	e.exec(`INSERT INTO referral_codes (telegram_id, code) VALUES ($1, 'tgcode22'), ($2, 'webcode2')`, tg, e.web)
	// Бот пригласил сайт (сам себя) и друга; самого бота пригласил наставник.
	e.exec(`INSERT INTO referrals (referee_telegram_id, referrer_telegram_id, status, converted_at) VALUES
		($1, $2, 'converted', now()), ($3, $2, 'converted', now()), ($2, $4, 'pending', NULL)`, e.web, tg, friend, mentor)
	e.exec(`INSERT INTO referral_reward_grants (referrer_telegram_id, months_granted) VALUES ($1, 1)`, tg)
	e.must(e.pay(e.web, 30, "p1"))

	if m := e.merged(); m.To != e.web {
		t.Fatalf("%+v", m)
	}
	if got := e.text(`SELECT string_agg(referee_telegram_id || '<' || referrer_telegram_id || status, ',' ORDER BY referee_telegram_id) FROM referrals`); got !=
		fmt.Sprintf("%d<%dconverted,%d<%dpending", friend, e.web, e.web, mentor) {
		t.Fatalf("приглашения: %s", got)
	}
	if got := e.text(`SELECT sum(months_granted) FROM referral_reward_grants WHERE referrer_telegram_id = $1`, e.web); got != "1" {
		t.Fatalf("награды: %s", got)
	}
	// Старая ссылка-приглашение продолжает вести к тому же человеку.
	const newcomer = int64(8003)
	e.must(e.subs.HandleReferralAttribute(e.ctx, &kafkacontracts.ReferralAttributeCommand{RefereeTelegramID: newcomer, ReferrerCode: "tgcode22"}))
	if got := e.text(`SELECT referrer_telegram_id FROM referrals WHERE referee_telegram_id = $1`, newcomer); got != fmt.Sprint(e.web) {
		t.Fatalf("приглашение по старой ссылке: %s", got)
	}
}

// Оплата и привязка в один миг: оплата не теряется и не применяется дважды.
func TestMergeRacesWithPayment(t *testing.T) {
	for i := range 6 {
		e := setup(t)
		e.trial(tg)
		e.trial(e.web)
		var wg sync.WaitGroup
		var linkErr error
		payErrs := make([]error, 3)
		wg.Go(func() {
			_, linkErr = accounts.LinkTelegram(e.ctx, e.pool, e.web, accounts.Profile{TelegramID: tg}, Accounts)
		})
		for n := range payErrs {
			wg.Go(func() { payErrs[n] = e.pay(tg, 30, "race") })
		}
		wg.Wait()
		e.must(linkErr)
		for _, err := range payErrs {
			e.must(err)
		}
		owner := e.text(`SELECT account_id FROM accounts WHERE telegram_id = $1`, tg)
		got := e.text(`SELECT round(extract(epoch FROM expires_at - now()) / 86400) || status FROM user_subscriptions WHERE telegram_id = $1::bigint`, owner)
		// Пробный период одного (7) и оплата (30); если оплата пришла первой, у
		// платного аккаунта к сроку уже прибавлен его собственный пробный.
		if got != "37active" {
			t.Fatalf("гонка %d: %s", i, got)
		}
		if n := e.text(`SELECT count(*) FROM subscription_grants WHERE source = 'paid'`); n != "1" {
			t.Fatalf("гонка %d: начислений %s", i, n)
		}
	}
}

// Устройство подключается к поглощаемому в тот же миг: оно не остаётся за
// закрытым аккаунтом.
func TestMergeRacesWithDevice(t *testing.T) {
	for range 4 {
		e := setup(t)
		e.must(e.pay(tg, 30, "p1"))
		e.trial(e.web)
		var wg sync.WaitGroup
		wg.Go(func() { e.link() })
		for n := range 4 {
			wg.Go(func() { e.connect(e.web, n) })
		}
		wg.Wait()
		for n := range 4 {
			e.connect(e.web, n)
		}
		if got := e.text(`SELECT count(*) FILTER (WHERE account_id = $1 AND status = 'active') || '/' || count(*) FROM subscription_devices`, tg); got != "4/4" {
			t.Fatalf("устройства после гонки: %s", got)
		}
	}
}
