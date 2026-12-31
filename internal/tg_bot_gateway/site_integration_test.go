//go:build integration

package tg_bot_gateway

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/nudges"
	"vpn-platform/internal/webauth"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// Бот на настоящей базе: вход с сайта, адресация по аккаунту и подсказки.

type dbEnv struct {
	*App
	t    *testing.T
	ft   *fakeTelegram
	pub  *fakePublisher
	pool *pgxpool.Pool
}

func newDBEnv(t *testing.T) *dbEnv {
	app, ft, pub := newTestApp(t)
	pool := testdb.New(t)
	app.pgPool = pool
	app.accounts = accounts.NewRepository(pool)
	app.stateStore = NewPostgresStateStore(pool)
	app.site = testSite(t)
	app.site.auth = webauth.NewRepository(pool, app.site.keys)
	return &dbEnv{App: app, t: t, ft: ft, pub: pub, pool: pool}
}

func (e *dbEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *dbEnv) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *dbEnv) say(id int64, username, text string) {
	e.handleUpdate(context.Background(), tgbotapi.Update{Message: &tgbotapi.Message{
		MessageID: 1, From: &tgbotapi.User{ID: id, UserName: username, FirstName: "Имя"},
		Chat: &tgbotapi.Chat{ID: id, Type: "private"}, Text: text,
	}})
}

// webAccount — аккаунт сайта с привязанным (tg != 0) или не привязанным Telegram.
func (e *dbEnv) webAccount(email string, tg int64) int64 {
	e.t.Helper()
	var id int64
	if err := e.pool.QueryRow(context.Background(), `
		INSERT INTO accounts (account_id, email, email_key, email_verified_at, telegram_id)
		VALUES (nextval('account_id_seq'), $1, $1, now(), NULLIF($2::bigint, 0)) RETURNING account_id`, email, tg).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

var codeRe = regexp.MustCompile(`<code>(\d{6})</code>`)

func TestSiteRequestSendsCodeWithoutCreatingAnything(t *testing.T) {
	e := newDBEnv(t)
	ctx := context.Background()
	ch, arg, err := e.site.auth.StartTelegram(ctx, webauth.Start{Purpose: webauth.PurposeLogin, Browser: "b", ClientLabel: "Safari, iPhone"}, "someone", false)
	if err != nil {
		t.Fatal(err)
	}
	e.say(9001, "real_name", "/start "+arg)
	msg := e.ft.last(t)
	m := codeRe.FindStringSubmatch(msg.Params["text"])
	if m == nil || msg.Params["chat_id"] != "9001" || !strings.Contains(msg.Params["text"], "Safari, iPhone") {
		t.Fatalf("message %v", msg.Params)
	}
	if n := e.count(`SELECT count(*) FROM accounts`) + e.count(`SELECT count(*) FROM telegram_users`) + e.count(`SELECT count(*) FROM tg_chat_states WHERE telegram_id=9001 AND state->>'welcome_shown'='true'`); n != 0 {
		t.Fatalf("opening the link created %d records", n)
	}
	if e.pub.count() != 0 {
		t.Fatalf("commands %v", e.pub.msgs)
	}
	// Повторное открытие кода не дублирует, чужой Telegram его не получает.
	e.say(9001, "real_name", "/start "+arg)
	if strings.Contains(e.ft.last(t).Params["text"], "<code>") {
		t.Fatal("the code is sent twice")
	}
	e.say(9002, "stranger", "/start "+arg)
	if s := e.ft.last(t).Params["text"]; !strings.Contains(s, "другого аккаунта") {
		t.Fatalf("stranger: %s", s)
	}
	got, err := e.site.auth.Get(ctx, ch.ID, "b")
	if err != nil || got.Telegram.TelegramID != 9001 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestUndeliveredCodeCanBeRequestedAgain(t *testing.T) {
	e := newDBEnv(t)
	_, arg, err := e.site.auth.StartTelegram(context.Background(), webauth.Start{Purpose: webauth.PurposeLogin, Browser: "b"}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	body := `{"ok":false,"error_code":500,"description":"Internal Server Error"}`
	e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
	e.say(9001, "", "/start "+arg)
	e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
	e.say(9001, "", "/start "+arg)
	if !strings.Contains(e.ft.last(t).Params["text"], "<code>") {
		t.Fatalf("no code after a failed message: %s", e.ft.last(t).Params["text"])
	}
}

// Человек ввёл на сайте своё имя: код приходит сразу, ссылку он не открывал.
func TestSiteCodeIsSentToTheNameOwner(t *testing.T) {
	ctx := context.Background()
	const tooMany = `{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 3","parameters":{"retry_after":3}}`

	// seed — два пользователя бота. У первого в базе старое имя: сейчас его
	// носит второй.
	seed := func(t *testing.T) *dbEnv {
		e := newDBEnv(t)
		e.exec(`INSERT INTO telegram_users (telegram_id, username, last_seen_at) VALUES
			(9001, 'House_Fan', now()), (9002, 'house_fan', now() - interval '1 day')`)
		e.ft.set(func(ft *fakeTelegram) { ft.chats = map[string]string{"9001": "renamed", "9002": "House_fan"} })
		return e
	}
	ask := func(e *dbEnv, name string) (*webauth.Challenge, string) {
		e.t.Helper()
		ch, arg, err := e.site.auth.StartTelegram(ctx, webauth.Start{Purpose: webauth.PurposeLogin, Browser: "b"}, name, true)
		if err != nil {
			e.t.Fatal(err)
		}
		return ch, arg
	}
	deliver := func(e *dbEnv, ch *webauth.Challenge) error {
		return e.sendKafkaNotificationToUser(ctx, &kafkacontracts.TgNotification{SiteRequest: ch.ID})
	}
	verify := func(e *dbEnv, ch *webauth.Challenge, text string) (*webauth.Challenge, error) {
		m := codeRe.FindStringSubmatch(text)
		if m == nil {
			e.t.Fatalf("no code in %q", text)
		}
		return e.site.auth.Verify(ctx, ch.ID, "b", 0, m[1], func(context.Context, pgx.Tx, *webauth.Challenge) error { return nil })
	}

	t.Run("one code to the present owner", func(t *testing.T) {
		e := seed(t)
		ch, _ := ask(e, "HOUSE_fan")
		for range 3 { // повторная доставка Kafka
			if err := deliver(e, ch); err != nil {
				t.Fatal(err)
			}
		}
		msgs := e.ft.sent("sendMessage")
		if len(msgs) != 1 || msgs[0].Params["chat_id"] != "9002" || !strings.Contains(msgs[0].Params["text"], "10 минут,") {
			t.Fatalf("messages %+v", msgs)
		}
		if strings.Contains(msgs[0].Params["text"], "а вы пишете как") {
			t.Fatalf("the name matches: %s", msgs[0].Params["text"])
		}
		if n := e.count(`SELECT count(*) FROM telegram_users WHERE telegram_id = 9001 AND username = 'renamed'`); n != 1 {
			t.Fatal("the outdated name is kept")
		}
		got, err := verify(e, ch, msgs[0].Params["text"])
		if err != nil || got.Telegram.TelegramID != 9002 || got.Telegram.Username != "House_fan" {
			t.Fatalf("%+v %v", got, err)
		}
	})

	t.Run("unknown and outdated names get nothing", func(t *testing.T) {
		e := seed(t)
		e.ft.set(func(ft *fakeTelegram) { ft.chats["9002"] = "" }) // имя убрано
		for _, name := range []string{"nobody_here", "house_fan"} {
			ch, arg := ask(e, name)
			if err := deliver(e, ch); err != nil {
				t.Fatal(err)
			}
			if msgs := e.ft.sent("sendMessage"); len(msgs) != 0 {
				t.Fatalf("%s: messages %+v", name, msgs)
			}
			// Ссылка из того же запроса работает.
			e.say(9003, "nobody_here", "/start "+arg)
			if _, err := verify(e, ch, e.ft.last(t).Params["text"]); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			e.ft.reqs = nil
		}
	})

	t.Run("rate limit is retried", func(t *testing.T) {
		e := seed(t)
		ch, _ := ask(e, "house_fan")
		body := tooMany
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
		for range 7 { // повторы не расходуют число кодов
			if err := deliver(e, ch); err == nil {
				t.Fatal("a rejected message is reported as delivered")
			}
		}
		e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
		if err := deliver(e, ch); err != nil {
			t.Fatal(err)
		}
		if _, err := verify(e, ch, e.ft.last(t).Params["text"]); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("name check failure is retried", func(t *testing.T) {
		e := seed(t)
		ch, _ := ask(e, "house_fan")
		body := tooMany
		e.ft.set(func(ft *fakeTelegram) { ft.chatFail = &body })
		if err := deliver(e, ch); err == nil || len(e.ft.sent("sendMessage")) != 0 {
			t.Fatalf("%v", err)
		}
		e.ft.set(func(ft *fakeTelegram) { ft.chatFail = nil })
		if err := deliver(e, ch); err != nil || len(e.ft.sent("sendMessage")) != 1 {
			t.Fatalf("%v", err)
		}
	})

	t.Run("lost answer is not repeated", func(t *testing.T) {
		e := seed(t)
		ch, _ := ask(e, "house_fan")
		abort := ""
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &abort })
		if err := deliver(e, ch); err != nil {
			t.Fatal(err)
		}
		sent := e.ft.last(t).Params["text"]
		n := len(e.ft.sent("sendMessage"))
		e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
		if err := deliver(e, ch); err != nil || len(e.ft.sent("sendMessage")) != n {
			t.Fatalf("repeated: %v", err)
		}
		// Сообщение могло дойти: код из него действует.
		if _, err := verify(e, ch, sent); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("blocked bot leaves the link", func(t *testing.T) {
		e := seed(t)
		ch, arg := ask(e, "house_fan")
		body := `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
		if err := deliver(e, ch); err != nil {
			t.Fatal(err)
		}
		e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
		if n := e.count(`SELECT count(*) FROM accounts WHERE telegram_id = 9002 AND bot_blocked_at IS NOT NULL`); n != 1 {
			t.Fatal("the block is not saved")
		}
		e.say(9002, "house_fan", "/start "+arg)
		if _, err := verify(e, ch, e.ft.last(t).Params["text"]); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("confirmation goes to the linked telegram", func(t *testing.T) {
		e := seed(t)
		// Аккаунт бота для этого номера уже есть: привязываем к нему почту.
		e.exec(`UPDATE accounts SET email = 'a@example.com', email_key = 'a@example.com' WHERE telegram_id = 9002`)
		ch, _, err := e.site.auth.StartTelegram(ctx, webauth.Start{Purpose: webauth.PurposeReauth, Browser: "b", AccountID: 9002, SessionID: 5}, "", true)
		if err != nil {
			t.Fatal(err)
		}
		if err := deliver(e, ch); err != nil {
			t.Fatal(err)
		}
		if m := e.ft.last(t); m.Params["chat_id"] != "9002" || !strings.Contains(m.Params["text"], "Подтверждение на сайте") {
			t.Fatalf("%+v", m)
		}
	})
}

// Имена тех, кто не писал боту сутки, сверяются с Telegram.
func TestNamesAreCheckedInTheBackground(t *testing.T) {
	e := newDBEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO telegram_users (telegram_id, username, first_name, last_seen_at) VALUES
		(1, NULL,        'Анна', NULL),
		(2, 'old_name',  'Борис', now() - interval '3 days'),
		(3, 'just_here', 'Вера', now() - interval '1 minute'),
		(4, 'left_name', 'Глеб', now() - interval '9 days')`)
	e.ft.set(func(ft *fakeTelegram) { ft.chats = map[string]string{"1": "anna_new", "2": "", "3": "must_not_ask"} })
	name := func(id int64) string {
		var s string
		if err := e.pool.QueryRow(ctx, `SELECT COALESCE(username, '-') || '/' || first_name FROM telegram_users WHERE telegram_id = $1`, id).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// Telegram просит подождать: порция прерывается, ничего не теряется.
	body := `{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 90","parameters":{"retry_after":90}}`
	e.ft.set(func(ft *fakeTelegram) { ft.chatFail = &body })
	if wait, err := e.checkNames(ctx); err == nil || wait < 90*time.Second || len(e.ft.sent("getChat")) != 1 {
		t.Fatalf("wait %s, %v", wait, err)
	}
	e.ft.set(func(ft *fakeTelegram) { ft.chatFail = nil })
	if wait, err := e.checkNames(ctx); err != nil || wait != nameCheckIdle {
		t.Fatalf("wait %s, %v", wait, err)
	}
	for id, want := range map[int64]string{1: "anna_new/Анна", 2: "-/Борис", 3: "just_here/Вера", 4: "left_name/Глеб"} {
		if got := name(id); got != want {
			t.Errorf("user %d: %s, want %s", id, got, want)
		}
	}
	// До следующих суток никого не спрашиваем повторно.
	n := len(e.ft.sent("getChat"))
	if _, err := e.checkNames(ctx); err != nil || len(e.ft.sent("getChat")) != n {
		t.Fatalf("asked again: %d → %d, %v", n, len(e.ft.sent("getChat")), err)
	}
}

// Telegram привязан к аккаунту сайта: команды уходят от его имени, а
// уведомления — в этот чат.
func TestLinkedTelegramWorksForTheSiteAccount(t *testing.T) {
	e := newDBEnv(t)
	ctx := context.Background()
	id := e.webAccount("a@example.com", 9100)
	e.say(9100, "u", btnMySubscription)
	e.say(9100, "u", btnTrial)
	e.say(9100, "u", "/start ref_code1234")
	for _, m := range e.pub.msgs {
		owner := m.Raw["telegram_id"]
		if owner == nil {
			owner = m.Raw["referee_telegram_id"]
		}
		if int64(owner.(float64)) != id || m.Key != strconv.FormatInt(id, 10) {
			t.Fatalf("command %+v is not for account %d", m, id)
		}
	}
	if e.pub.count() != 3 {
		t.Fatalf("commands %d", e.pub.count())
	}
	if n := e.count(`SELECT count(*) FROM accounts`); n != 1 {
		t.Fatalf("accounts %d: the bot created a second one", n)
	}
	if err := e.sendKafkaNotificationToUser(ctx, &kafkacontracts.TgNotification{TelegramID: id, Message: "paid"}); err != nil {
		t.Fatal(err)
	}
	if m := e.ft.last(t); m.Params["chat_id"] != "9100" || m.Params["text"] != "paid" {
		t.Fatalf("notification %v", m.Params)
	}
	// Без Telegram писать некуда — и это не ошибка.
	before := len(e.ft.sent("sendMessage"))
	if err := e.sendKafkaNotificationToUser(ctx, &kafkacontracts.TgNotification{TelegramID: e.webAccount("b@example.com", 0), Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if n := len(e.ft.sent("sendMessage")); n != before {
		t.Fatal("a message was sent to an account without telegram")
	}
}

func TestNudgeDelivery(t *testing.T) {
	ctx := context.Background()
	const user = int64(9200)
	// seed — подсказка 3-го дня в состоянии queued у действующего триала.
	seed := func(e *dbEnv) int64 {
		e.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, user)
		e.exec(`INSERT INTO user_subscriptions (telegram_id, status, trial_used, expires_at) VALUES ($1, 'trial', true, now() + interval '4 days')`, user)
		var id int64
		if err := e.pool.QueryRow(ctx, `
			INSERT INTO user_nudges (account_id, kind, ref_key, anchor_at, due_at, expires_at, next_check_at, status)
			VALUES ($1, 'trial_day3', 'trial:1', now() - interval '49 hours', now() - interval '1 hour', now() + interval '23 hours', now(), 'queued')
			RETURNING id`, user).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	deliver := func(e *dbEnv, id int64) {
		if err := e.sendKafkaNotificationToUser(ctx, &kafkacontracts.TgNotification{TelegramID: user, Message: "stale text", NudgeID: id}); err != nil {
			t.Fatal(err)
		}
	}
	state := func(e *dbEnv) string {
		var s string
		if err := e.pool.QueryRow(ctx, `SELECT status || '/' || reason FROM user_nudges`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	t.Run("sent once", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		for range 3 { // повторная доставка Kafka
			deliver(e, id)
		}
		msgs := e.ft.sent("sendMessage")
		if len(msgs) != 1 || msgs[0].Params["chat_id"] != "9200" || !strings.Contains(msgs[0].Params["text"], "третий день") {
			t.Fatalf("messages %+v", msgs)
		}
		if state(e) != "sent/" || e.count(`SELECT count(*) FROM user_nudges WHERE message_id = 1 AND sent_at IS NOT NULL`) != 1 {
			t.Fatalf("state %s", state(e))
		}
	})

	t.Run("conditions are checked again before sending", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		e.exec(`UPDATE user_subscriptions SET status='active'`) // оплатил, пока сообщение было в очереди
		deliver(e, id)
		if len(e.ft.sent("sendMessage")) != 0 || state(e) != "skipped/paid" {
			t.Fatalf("state %s", state(e))
		}
	})

	t.Run("lost answer is not repeated", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		abort := ""
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &abort })
		deliver(e, id)
		e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
		n := len(e.ft.sent("sendMessage"))
		deliver(e, id)
		if state(e) != "uncertain/no_response" || len(e.ft.sent("sendMessage")) != n {
			t.Fatalf("state %s, messages %d → %d", state(e), n, len(e.ft.sent("sendMessage")))
		}
	})

	t.Run("blocked bot stops further tips", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		body := `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
		deliver(e, id)
		e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
		if state(e) != "skipped/telegram_403" || e.count(`SELECT count(*) FROM accounts WHERE bot_blocked_at IS NOT NULL`) != 1 {
			t.Fatalf("state %s", state(e))
		}
		e.say(user, "back", "/start") // разблокировал и вернулся
		if e.count(`SELECT count(*) FROM accounts WHERE bot_blocked_at IS NOT NULL`) != 0 {
			t.Fatal("the bot still considers itself blocked")
		}
	})

	t.Run("rate limit returns it to the schedule", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		body := `{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 30","parameters":{"retry_after":30}}`
		e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
		deliver(e, id)
		if state(e) != "scheduled/rate_limited" || e.count(`SELECT count(*) FROM user_nudges WHERE next_check_at > now() + interval '20 seconds'`) != 1 {
			t.Fatalf("state %s", state(e))
		}
	})

	t.Run("tips can be switched off and on", func(t *testing.T) {
		e := newDBEnv(t)
		id := seed(e)
		tap := func(data string) {
			e.handleCallbackQuery(ctx, &tgbotapi.CallbackQuery{ID: "c", From: &tgbotapi.User{ID: user}, Data: data,
				Message: &tgbotapi.Message{MessageID: 1, Chat: &tgbotapi.Chat{ID: user, Type: "private"}}})
		}
		tap("a:" + string(kafkacontracts.TgActionTipsOff))
		if e.count(`SELECT count(*) FROM accounts WHERE NOT tips_enabled`) != 1 {
			t.Fatal("tips are still on")
		}
		deliver(e, id)
		if state(e) != "skipped/tips_disabled" {
			t.Fatalf("state %s", state(e))
		}
		tap("a:" + string(actionTipsOn))
		if e.count(`SELECT count(*) FROM accounts WHERE tips_enabled`) != 1 {
			t.Fatal("tips are still off")
		}
	})

	if nudges.TrialDay3 != "trial_day3" {
		t.Fatal("kind name changed: the seed above is stale")
	}
}

// База недоступна: команда не отправляется — неизвестно, чей это аккаунт.
func TestCommandsAreNotSentWithoutTheDatabase(t *testing.T) {
	e := newDBEnv(t)
	e.pool.Close()
	e.App.stateStore = NewMemoryStateStore()
	e.say(9300, "u", btnTrial)
	if e.pub.count() != 0 || !strings.Contains(e.ft.last(t).Params["text"], "временно недоступен") {
		t.Fatalf("commands %v, answer %s", e.pub.msgs, e.ft.last(t).Params["text"])
	}
}
