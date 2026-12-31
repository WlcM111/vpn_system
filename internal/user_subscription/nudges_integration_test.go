//go:build integration

package user_subscription

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/merge"
	"vpn-platform/internal/nudges"
)

// ============================================================================
// Помощь через час без трафика и подсказки 3-го и 5-го дня. Время передаётся
// явно (ProcessNudges), показания узлов записываются напрямую в таблицы.
// ============================================================================

type nudgeEnv struct {
	t    *testing.T
	pool *pgxpool.Pool
	svc  *Service
	acc  int64
	t0   time.Time // первая выдача доступа
}

func newNudgeEnv(t *testing.T, acc int64) *nudgeEnv {
	pool := testdb.New(t)
	return &nudgeEnv{t: t, pool: pool, svc: NewService(NewRepository(pool), "https://sub.test/sub/", "LT"), acc: acc}
}

func (e *nudgeEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *nudgeEnv) scan(dst any, sql string, args ...any) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(dst); err != nil {
		e.t.Fatal(err)
	}
}

// trial активирует пробный период командой бота и выдаёт ключ на двух узлах.
func (e *nudgeEnv) trial() {
	e.t.Helper()
	if err := e.svc.HandleStartTrial(context.Background(), &kafkacontracts.StartTrialCommand{TelegramID: e.acc}); err != nil {
		e.t.Fatal(err)
	}
	e.scan(&e.t0, `SELECT issued_at FROM access_first_issues WHERE account_id=$1`, e.acc)
	e.key("ee-1", "eu-1")
	e.key("us-1", "us-1")
}

func (e *nudgeEnv) key(node, server string) {
	e.exec(`INSERT INTO vpn_servers (server_key, country_code, title) VALUES ($1, 'XX', $1) ON CONFLICT DO NOTHING`, server)
	e.exec(`INSERT INTO subscription_devices (account_id, hwid_hash, status, added_at)
	        VALUES ($1, repeat('a', 64), 'active', now()) ON CONFLICT DO NOTHING`, e.acc)
	e.exec(`INSERT INTO vpn_device_credentials (device_id, telegram_id, item_key, server_key, node_id, inbound_tag, email, vless_uuid, enabled)
	        SELECT id, account_id, $2, $2, $3, 'in', $4, gen_random_uuid()::text, true
	        FROM subscription_devices WHERE account_id = $1`, e.acc, server, node, "u@"+node)
}

// report — отчёт узла: показания сняты в at, Xray запущен в started.
func (e *nudgeEnv) report(node string, bytes int64, at, started time.Time) {
	e.exec(`INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink, reported_at)
	        VALUES ($1, $2, 0, $3, $4)
	        ON CONFLICT (telegram_id, node_id) DO UPDATE SET downlink = EXCLUDED.downlink, reported_at = EXCLUDED.reported_at`,
		e.acc, node, bytes, at)
	e.exec(`INSERT INTO vpn_node_telemetry (node_id, reported_at, xray_started_at, hysteria_accounting, listed_keys)
	        VALUES ($1, $2, $3, true, ARRAY['u@' || $1::text])
	        ON CONFLICT (node_id) DO UPDATE SET reported_at = EXCLUDED.reported_at, xray_started_at = EXCLUDED.xray_started_at`,
		node, at, started)
}

func (e *nudgeEnv) reportBoth(bytes int64, at time.Time) {
	e.report("ee-1", bytes, at, e.t0.Add(-24*time.Hour))
	e.report("us-1", 0, at, e.t0.Add(-24*time.Hour))
}

func (e *nudgeEnv) process(now time.Time) int {
	e.t.Helper()
	n, err := e.svc.ProcessNudges(context.Background(), now)
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *nudgeEnv) nudge(kind nudges.Kind) (status, reason string) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(),
		`SELECT status, reason FROM user_nudges WHERE account_id=$1 AND kind=$2`, e.acc, string(kind)).Scan(&status, &reason); err != nil {
		e.t.Fatalf("nudge %s: %v", kind, err)
	}
	return status, reason
}

func (e *nudgeEnv) want(kind nudges.Kind, status, reason string) {
	e.t.Helper()
	if s, r := e.nudge(kind); s != status || r != reason {
		e.t.Fatalf("%s: status=%s reason=%s, want %s/%s", kind, s, r, status, reason)
	}
}

// messages — сообщения подсказок в очереди боту.
func (e *nudgeEnv) messages() []kafkacontracts.TgNotification {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT payload FROM event_outbox WHERE topic='tg.notifications' ORDER BY id`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []kafkacontracts.TgNotification
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			e.t.Fatal(err)
		}
		var n kafkacontracts.TgNotification
		if err := json.Unmarshal(raw, &n); err != nil {
			e.t.Fatal(err)
		}
		if n.NudgeID != 0 {
			out = append(out, n)
		}
	}
	return out
}

func TestNoTrafficHelpAtTheHourBoundary(t *testing.T) {
	e := newNudgeEnv(t, 501)
	e.trial()

	e.reportBoth(0, e.t0.Add(59*time.Minute+50*time.Second))
	if n := e.process(e.t0.Add(time.Hour - time.Second)); n != 0 {
		t.Fatalf("sent before the hour: %d", n)
	}
	e.want(nudges.NoTraffic, "scheduled", "")
	// Ровно час, но последний отчёт снят до него.
	if n := e.process(e.t0.Add(time.Hour)); n != 0 {
		t.Fatalf("sent on a report taken before the hour: %d", n)
	}
	e.want(nudges.NoTraffic, "scheduled", "telemetry_stale")

	e.reportBoth(0, e.t0.Add(time.Hour))
	if n := e.process(e.t0.Add(time.Hour + 3*time.Minute)); n != 1 {
		t.Fatalf("queued %d, want 1", n)
	}
	e.want(nudges.NoTraffic, "queued", "")
	msgs := e.messages()
	if len(msgs) != 1 || msgs[0].TelegramID != 501 || msgs[0].NudgeID == 0 {
		t.Fatalf("messages %+v", msgs)
	}
	var actions []string
	for _, b := range msgs[0].Buttons {
		actions = append(actions, string(b.Action))
	}
	if got := strings.Join(actions, ","); got != "connect,support,tips_off" {
		t.Fatalf("buttons %s", got)
	}
	// Повторные проходы, повторная выдача ссылки и новый запуск сервиса.
	if err := e.svc.HandleGetLinks(context.Background(), &kafkacontracts.GetLinksCommand{TelegramID: 501}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if n := e.process(e.t0.Add(time.Hour + time.Duration(5+i)*time.Minute)); n != 0 {
			t.Fatalf("queued again: %d", n)
		}
	}
	if len(e.messages()) != 1 {
		t.Fatal("duplicate help message")
	}
}

func TestNoTrafficHelpSkippedWhenTrafficExists(t *testing.T) {
	for name, traffic := range map[string]func(e *nudgeEnv){
		// Трафик на любом узле, даже если другой молчит.
		"bytes on one node": func(e *nudgeEnv) { e.report("us-1", 1, e.t0.Add(10*time.Minute), e.t0.Add(-time.Hour)) },
		// Отдельный Hysteria2 счётчиков не ведёт, но подключение видно.
		"hysteria connection": func(e *nudgeEnv) {
			e.reportBoth(0, e.t0.Add(61*time.Minute))
			e.exec(`UPDATE vpn_user_traffic_node SET last_connect_at=$2 WHERE telegram_id=$1 AND node_id='us-1'`, e.acc, e.t0.Add(5*time.Minute))
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newNudgeEnv(t, 502)
			e.trial()
			traffic(e)
			if n := e.process(e.t0.Add(62 * time.Minute)); n != 0 {
				t.Fatalf("help sent to a connected user: %d", n)
			}
			e.want(nudges.NoTraffic, "skipped", "has_traffic")
		})
	}
}

// Неизвестность — не ноль: пока показаний не хватает, сообщение ждёт, а после
// окна актуальности отменяется.
func TestNoTrafficHelpWaitsForTelemetry(t *testing.T) {
	e := newNudgeEnv(t, 503)
	e.trial()
	at := func(d time.Duration) time.Time { return e.t0.Add(d) }

	e.report("ee-1", 0, at(61*time.Minute), at(-time.Hour))
	e.process(at(62 * time.Minute)) // второй узел молчит
	e.want(nudges.NoTraffic, "scheduled", "telemetry_stale")

	e.reportBoth(0, at(65*time.Minute))
	e.process(at(75 * time.Minute)) // отчёт устарел
	e.want(nudges.NoTraffic, "scheduled", "telemetry_stale")

	// Xray перезапущен после выдачи: ноль значим только через час наблюдения.
	e.report("ee-1", 0, at(80*time.Minute), at(70*time.Minute))
	e.report("us-1", 0, at(80*time.Minute), at(-time.Hour))
	e.process(at(80 * time.Minute))
	e.want(nudges.NoTraffic, "scheduled", "counters_reset")

	// Агент прежней версии не сообщает о подключениях Hysteria2.
	e.exec(`UPDATE vpn_node_telemetry SET hysteria_accounting=false, xray_started_at=$1`, at(-time.Hour))
	e.exec(`INSERT INTO vpn_hysteria_endpoints (hysteria_key, server_key, address) VALUES ('hy', 'us-1', 'h.test')`)
	e.process(at(83 * time.Minute))
	e.want(nudges.NoTraffic, "scheduled", "hysteria_not_reported")

	if n := e.process(at(6 * time.Hour)); n != 0 {
		t.Fatalf("sent after the window: %d", n)
	}
	e.want(nudges.NoTraffic, "skipped", "window_passed")
	if len(e.messages()) != 0 {
		t.Fatal("message sent without data")
	}
}

func TestTrialTipsOnDaysThreeAndFive(t *testing.T) {
	e := newNudgeEnv(t, 504)
	e.trial()
	e.reportBoth(1<<20, e.t0.Add(time.Hour))
	var expires time.Time
	e.scan(&expires, `SELECT expires_at FROM user_subscriptions WHERE telegram_id=504`)
	if got := expires.Sub(e.t0); got.Round(time.Second) != 7*24*time.Hour {
		t.Fatalf("trial length %s", got)
	}

	if n := e.process(e.t0.Add(48*time.Hour - time.Second)); n != 0 {
		t.Fatalf("day 3 tip is early: %d", n)
	}
	if n := e.process(e.t0.Add(48 * time.Hour)); n != 1 {
		t.Fatalf("day 3 tip: %d", n)
	}
	if n := e.process(e.t0.Add(96*time.Hour - time.Second)); n != 0 {
		t.Fatalf("day 5 tip is early: %d", n)
	}
	if n := e.process(e.t0.Add(96 * time.Hour)); n != 1 {
		t.Fatalf("day 5 tip: %d", n)
	}
	msgs := e.messages()
	if len(msgs) != 2 {
		t.Fatalf("messages %d", len(msgs))
	}
	if !strings.Contains(msgs[0].Message, "третий день") || !strings.Contains(msgs[0].Message, "другой вариант") {
		t.Fatalf("day 3 text: %s", msgs[0].Message)
	}
	if !strings.Contains(msgs[1].Message, "3 дня") || !strings.Contains(msgs[1].Message, "прибавятся") {
		t.Fatalf("day 5 text: %s", msgs[1].Message)
	}
	// Подсказки ничего не меняют в подписке.
	var after time.Time
	e.scan(&after, `SELECT expires_at FROM user_subscriptions WHERE telegram_id=504`)
	if !after.Equal(expires) {
		t.Fatalf("tips moved the end of the trial: %s → %s", expires, after)
	}
}

func TestTrialTipsStopWhenNotRelevant(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name, reason string
		change       func(e *nudgeEnv)
	}{
		{"paid early", "paid", func(e *nudgeEnv) {
			if err := e.svc.HandleBillingPaymentSucceeded(ctx, &kafkacontracts.BillingPaymentSucceededEvent{
				CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription,
				TelegramID:   e.acc, OrderID: "o1", PaymentID: "p1", PlanCode: "monthly_30d", DurationDays: 30, PaidAt: time.Now(),
			}); err != nil {
				e.t.Fatal(err)
			}
		}},
		{"revoked", "no_access", func(e *nudgeEnv) {
			e.exec(`UPDATE user_subscriptions SET status='expired', expires_at=now() WHERE telegram_id=$1`, e.acc)
		}},
		{"tips off", "tips_disabled", func(e *nudgeEnv) {
			if err := accounts.NewRepository(e.pool).SetTips(ctx, e.acc, false); err != nil {
				e.t.Fatal(err)
			}
		}},
		{"bot blocked", "bot_blocked", func(e *nudgeEnv) {
			if err := accounts.NewRepository(e.pool).SetBotBlocked(ctx, e.acc, true); err != nil {
				e.t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newNudgeEnv(t, 505)
			e.trial()
			c.change(e)
			if n := e.process(e.t0.Add(49 * time.Hour)); n != 0 {
				t.Fatalf("sent %d", n)
			}
			e.want(nudges.TrialDay3, "skipped", c.reason)
			if n := e.process(e.t0.Add(97 * time.Hour)); n != 0 {
				t.Fatalf("sent %d", n)
			}
			e.want(nudges.TrialDay5, "skipped", c.reason)
		})
	}
}

// Аккаунт с сайта без Telegram: получателя нет, сообщение не уходит ни в
// Telegram, ни куда-либо ещё.
func TestNudgesNeverInventARecipient(t *testing.T) {
	e := newNudgeEnv(t, 0)
	e.scan(&e.acc, `INSERT INTO accounts (account_id, email, email_key, email_verified_at)
		VALUES (nextval('account_id_seq'), 'a@example.com', 'a@example.com', now()) RETURNING account_id`)
	e.trial()
	e.reportBoth(0, e.t0.Add(time.Hour))
	e.process(e.t0.Add(61 * time.Minute))
	e.want(nudges.NoTraffic, "skipped", "no_telegram")
	// Telegram привязан позже — следующая подсказка приходит владельцу.
	if _, err := accounts.LinkTelegram(context.Background(), e.pool, e.acc, accounts.Profile{TelegramID: 777}, merge.Accounts); err != nil {
		t.Fatal(err)
	}
	if n := e.process(e.t0.Add(49 * time.Hour)); n != 1 {
		t.Fatalf("day 3 tip after linking: %d", n)
	}
}

// Два обработчика одновременно: одно сообщение.
func TestNudgeQueuedOnceByParallelWorkers(t *testing.T) {
	e := newNudgeEnv(t, 506)
	e.trial()
	e.reportBoth(0, e.t0.Add(time.Hour))
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() { _, _ = e.svc.ProcessNudges(context.Background(), e.t0.Add(62*time.Minute)) })
	}
	wg.Wait()
	if n := len(e.messages()); n != 1 {
		t.Fatalf("messages %d", n)
	}
}

// Отправка оборвалась вместе с процессом: результат неизвестен, повтора нет.
func TestAbandonedSendingBecomesUncertain(t *testing.T) {
	e := newNudgeEnv(t, 507)
	e.trial()
	e.exec(`UPDATE user_nudges SET status='sending', updated_at=now() WHERE kind='trial_day3'`)
	e.exec(`UPDATE user_nudges SET status='queued' WHERE kind='no_traffic'`)
	e.process(e.t0.Add(5 * time.Minute))
	e.want(nudges.TrialDay3, "sending", "")
	e.want(nudges.NoTraffic, "queued", "")
	e.process(time.Now().Add(7 * time.Hour))
	e.want(nudges.TrialDay3, "uncertain", "interrupted")
	e.want(nudges.NoTraffic, "skipped", "window_passed")
}

// Первый запуск на живой базе: прошедшие подсказки не планируются.
func TestNudgeMigrationDoesNotSendStaleMessages(t *testing.T) {
	pool := testdb.Empty(t)
	for _, s := range []string{"platform", "billing-service", "tg-bot-gateway"} {
		testdb.Apply(t, pool, s, "")
	}
	testdb.Apply(t, pool, "user-subscription-service", "0011")
	ctx := context.Background()
	// id: сколько назад активирован триал.
	for id, ago := range map[int64]string{601: "10 minutes", 602: "50 hours", 603: "97 hours", 604: "30 days"} {
		status, expires := "trial", "now() + interval '7 days' - $2::interval"
		if id == 604 {
			status = "expired"
		}
		if _, err := pool.Exec(ctx, `INSERT INTO telegram_users (telegram_id, username) VALUES ($1, 'u')`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO user_subscriptions (telegram_id, status, trial_used, started_at, expires_at)
			VALUES ($1, '`+status+`', true, now() - $2::interval, `+expires+`)`, id, ago); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until, granted_at)
			VALUES ($1, 'trial', 'trial', 7, now() - $2::interval, now() - $2::interval + interval '7 days', now() - $2::interval)`, id, ago); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		testdb.Apply(t, pool, "user-subscription-service", "")
	}
	rows, err := pool.Query(ctx, `SELECT account_id, string_agg(kind, ',' ORDER BY due_at) FROM user_nudges GROUP BY 1 ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[int64]string{}
	for rows.Next() {
		var id int64
		var kinds string
		if err := rows.Scan(&id, &kinds); err != nil {
			t.Fatal(err)
		}
		got[id] = kinds
	}
	want := map[int64]string{601: "no_traffic,trial_day3,trial_day5", 602: "trial_day5"}
	if len(got) != len(want) || got[601] != want[601] || got[602] != want[602] {
		t.Fatalf("scheduled %v, want %v", got, want)
	}
	var first int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM access_first_issues`).Scan(&first); err != nil || first != 4 {
		t.Fatalf("first issues %d %v", first, err)
	}
}

// Пробный период — один на человека: псевдоним почты и повторный аккаунт
// второй триал не дают, в том числе когда почту привязали уже после триала.
func TestTrialIsGrantedOncePerPerson(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "https://sub.test/sub/", "LT")
	web := func(email string) int64 {
		var id int64
		if err := pool.QueryRow(ctx, `INSERT INTO accounts (account_id, email, email_key, email_verified_at)
			VALUES (nextval('account_id_seq'), $1, lower($1), now()) RETURNING account_id`, email).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	start := func(id int64) string {
		if err := svc.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: id}); err != nil {
			t.Fatal(err)
		}
		var status string
		if err := pool.QueryRow(ctx, `SELECT status FROM user_subscriptions WHERE telegram_id=$1`, id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		return status
	}

	a := web("Ivan.Petrov@gmail.com")
	if st := start(a); st != "trial" {
		t.Fatalf("first trial: %s", st)
	}
	for _, alias := range []string{"ivanpetrov+2@gmail.com", "i.v.a.n.petrov@googlemail.com"} {
		if st := start(web(alias)); st != "none" {
			t.Fatalf("%s got another trial: %s", alias, st)
		}
	}
	// Пользователь бота с триалом привязывает почту: её псевдоним тоже закрыт.
	if st := start(808); st != "trial" {
		t.Fatalf("bot trial: %s", st)
	}
	email, err := accounts.ParseEmail("masha@yandex.ru")
	if err != nil {
		t.Fatal(err)
	}
	if res, err := accounts.LinkEmail(ctx, pool, 808, email, merge.Accounts); err != nil || res.Outcome != accounts.OutcomeLinked {
		t.Fatalf("link: %+v %v", res, err)
	}
	if st := start(web("masha+new@ya.ru")); st != "none" {
		t.Fatalf("alias of a linked mailbox got a trial: %s", st)
	}
	// Одновременные запросы одного человека с двух аккаунтов: один триал.
	b, c := web("dup+1@example.com"), web("dup+2@example.com")
	var wg sync.WaitGroup
	for _, id := range []int64{b, c, b, c} {
		wg.Go(func() { _ = svc.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: id}) })
	}
	wg.Wait()
	var trials int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM subscription_grants WHERE source='trial' AND telegram_id = ANY($1)`, []int64{b, c}).Scan(&trials); err != nil || trials != 1 {
		t.Fatalf("trials %d %v", trials, err)
	}
}

// Событие об оплате, созданное до связывания, попадает действующему аккаунту.
func TestPaymentOfMergedAccountGoesToOwner(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	svc := NewService(NewRepository(pool), "https://sub.test/sub/", "LT")
	var web int64
	if err := pool.QueryRow(ctx, `INSERT INTO accounts (account_id, email, email_key, email_verified_at)
		VALUES (nextval('account_id_seq'), 'w@example.com', 'w@example.com', now()) RETURNING account_id`).Scan(&web); err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: 909}); err != nil {
		t.Fatal(err)
	}
	// Пустой веб-аккаунт поглощается аккаунтом бота.
	res, err := accounts.LinkTelegram(ctx, pool, web, accounts.Profile{TelegramID: 909, Username: "u"}, merge.Accounts)
	if err != nil || res.Outcome != accounts.OutcomeMerged || res.AccountID != 909 {
		t.Fatalf("link: %+v %v", res, err)
	}
	if err := svc.HandleBillingPaymentSucceeded(ctx, &kafkacontracts.BillingPaymentSucceededEvent{
		CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription,
		TelegramID:   web, OrderID: "o-web", PaymentID: "p-web", PlanCode: "monthly_30d", DurationDays: 30, PaidAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	var status string
	var days float64
	if err := pool.QueryRow(ctx, `SELECT status, EXTRACT(EPOCH FROM expires_at - now())/86400 FROM user_subscriptions WHERE telegram_id=909`).Scan(&status, &days); err != nil {
		t.Fatal(err)
	}
	if status != "active" || days < 36.9 || days > 37.1 {
		t.Fatalf("status=%s days=%.2f, want active 37", status, days)
	}
	var strays int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_subscriptions WHERE telegram_id=$1`, web).Scan(&strays); err != nil || strays != 0 {
		t.Fatalf("merged account got its own subscription: %d %v", strays, err)
	}
}

// Подписку не добавили ни в одно приложение: помощь нужна наверняка, и отчёты
// узлов ждать незачем. Попытка, которой не хватило номера или места, тоже не
// считается подключением.
func TestNoTrafficHelpWhenNeverAddedToAnApp(t *testing.T) {
	e := newNudgeEnv(t, 505)
	if err := e.svc.HandleStartTrial(context.Background(), &kafkacontracts.StartTrialCommand{TelegramID: e.acc}); err != nil {
		t.Fatal(err)
	}
	e.scan(&e.t0, `SELECT issued_at FROM access_first_issues WHERE account_id=$1`, e.acc)
	e.exec(`INSERT INTO subscription_devices (account_id, hwid_hash, status, status_reason) VALUES ($1, repeat('b', 64), 'waiting', 'trial_used')`, e.acc)
	if n := e.process(e.t0.Add(time.Hour - time.Second)); n != 0 {
		t.Fatalf("sent before the hour: %d", n)
	}
	if n := e.process(e.t0.Add(time.Hour + time.Second)); n != 1 {
		t.Fatalf("queued %d, want 1", n)
	}
}
