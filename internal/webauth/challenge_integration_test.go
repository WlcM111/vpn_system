//go:build integration

package webauth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/testdb"
)

type authEnv struct {
	t    *testing.T
	pool *pgxpool.Pool
	r    *Repository
}

func newAuthEnv(t *testing.T) *authEnv {
	pool := testdb.New(t)
	return &authEnv{t: t, pool: pool, r: NewRepository(pool, testKeys(t, testSecret))}
}

func (e *authEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *authEnv) email(browser string) (*Challenge, string) {
	e.t.Helper()
	ch, code, err := e.r.StartEmail(context.Background(), Start{Purpose: PurposeLogin, Browser: browser},
		accounts.Email{Address: "A@example.com", Key: "a@example.com"})
	if err != nil {
		e.t.Fatal(err)
	}
	return ch, code
}

func (e *authEnv) verify(id, browser, code string) error {
	_, err := e.r.Verify(context.Background(), id, browser, 0, code, func(context.Context, pgx.Tx, *Challenge) error { return nil })
	return err
}

func wrong(code string) string {
	b := []byte(code)
	b[0] = '0' + (b[0]-'0'+1)%10
	return string(b)
}

func TestCodeIsSingleUseAndBoundToBrowser(t *testing.T) {
	e := newAuthEnv(t)
	ch, code := e.email("browser-1")
	if err := e.verify(ch.ID, "browser-2", code); !errors.Is(err, ErrGone) {
		t.Fatalf("another browser: %v", err)
	}
	if err := e.verify(ch.ID, "browser-1", wrong(code)); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("wrong code: %v", err)
	}
	if err := e.verify(ch.ID, "browser-1", code); err != nil {
		t.Fatalf("right code: %v", err)
	}
	if err := e.verify(ch.ID, "browser-1", code); !errors.Is(err, ErrGone) {
		t.Fatalf("repeated code: %v", err)
	}
	// Код и идентификаторы не хранятся в открытом виде.
	var leaked int
	if err := e.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM web_auth_challenges c
		WHERE row_to_json(c)::text LIKE '%' || $1 || '%' OR row_to_json(c)::text LIKE '%browser-1%'`, code).Scan(&leaked); err != nil || leaked != 0 {
		t.Fatalf("plain values in the database: %d %v", leaked, err)
	}
}

func TestAttemptsAndExpiry(t *testing.T) {
	e := newAuthEnv(t)
	ch, code := e.email("b")
	for i := range maxAttempts - 1 {
		if err := e.verify(ch.ID, "b", wrong(code)); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("attempt %d: %v", i+1, err)
		}
	}
	if err := e.verify(ch.ID, "b", wrong(code)); !errors.Is(err, ErrTooMany) {
		t.Fatalf("last attempt: %v", err)
	}
	if err := e.verify(ch.ID, "b", code); !errors.Is(err, ErrTooMany) {
		t.Fatalf("right code after the limit: %v", err)
	}
	if _, _, err := e.r.ResendEmail(context.Background(), ch.ID, "b"); err == nil {
		t.Fatal("resend resets the attempt limit")
	}

	ch, code = e.email("b")
	e.exec(`UPDATE web_auth_challenges SET expires_at = now() - interval '1 second' WHERE id=$1`, ch.ID)
	if err := e.verify(ch.ID, "b", code); !errors.Is(err, ErrGone) {
		t.Fatalf("expired: %v", err)
	}
}

func TestReissueCancelsPreviousCode(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	ch, first := e.email("b")
	if _, _, err := e.r.ResendEmail(ctx, ch.ID, "b"); !errors.Is(err, ErrTooSoon) {
		t.Fatalf("resend before the delay: %v", err)
	}
	e.exec(`UPDATE web_auth_challenges SET last_sent_at = now() - interval '61 seconds'`)
	_, second, err := e.r.ResendEmail(ctx, ch.ID, "b")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		if err := e.verify(ch.ID, "b", first); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("previous code: %v", err)
		}
	}
	// Новая операция того же браузера закрывает прежнюю.
	next, _ := e.email("b")
	if err := e.verify(ch.ID, "b", second); !errors.Is(err, ErrGone) {
		t.Fatalf("code of the replaced challenge: %v", err)
	}
	for range maxSends - 1 {
		e.exec(`UPDATE web_auth_challenges SET last_sent_at = now() - interval '61 seconds'`)
		if _, _, err := e.r.ResendEmail(ctx, next.ID, "b"); err != nil {
			t.Fatal(err)
		}
	}
	e.exec(`UPDATE web_auth_challenges SET last_sent_at = now() - interval '61 seconds'`)
	if _, _, err := e.r.ResendEmail(ctx, next.ID, "b"); !errors.Is(err, ErrTooMany) {
		t.Fatalf("resend limit: %v", err)
	}
}

func TestParallelVerificationUsesCodeOnce(t *testing.T) {
	e := newAuthEnv(t)
	ch, code := e.email("b")
	var applied, ok atomic.Int32
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			_, err := e.r.Verify(context.Background(), ch.ID, "b", 0, code, func(context.Context, pgx.Tx, *Challenge) error {
				applied.Add(1)
				return nil
			})
			if err == nil {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	if applied.Load() != 1 || ok.Load() != 1 {
		t.Fatalf("applied %d, succeeded %d", applied.Load(), ok.Load())
	}
}

// Результат не сохранён — код не потрачен.
func TestFailedApplyKeepsTheCode(t *testing.T) {
	e := newAuthEnv(t)
	ch, code := e.email("b")
	boom := errors.New("db is down")
	if _, err := e.r.Verify(context.Background(), ch.ID, "b", 0, code, func(context.Context, pgx.Tx, *Challenge) error { return boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if err := e.verify(ch.ID, "b", code); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

func TestTelegramChallenge(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	start := func(browser string) (*Challenge, string) {
		ch, arg, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeLogin, Browser: browser, ClientLabel: "Chrome, Windows"}, "old_name", false)
		if err != nil {
			t.Fatal(err)
		}
		if !IsStartParam(arg) {
			t.Fatalf("start parameter %q", arg)
		}
		return ch, arg
	}
	a := accounts.Profile{TelegramID: 100, Username: "new_name"}
	b := accounts.Profile{TelegramID: 200, Username: "old_name"}

	ch, arg := start("b1")
	// Без перехода в бота вводить нечего.
	if err := e.verify(ch.ID, "b1", "000000"); !errors.Is(err, ErrGone) {
		t.Fatalf("before the bot: %v", err)
	}
	op, err := e.r.OpenTelegram(ctx, arg, a)
	if err != nil || op.Code == "" || op.UsernameHint != "old_name" || op.ClientLabel != "Chrome, Windows" {
		t.Fatalf("%+v %v", op, err)
	}
	// Ссылку открыл другой человек: код он не получает и запрос не перехватывает.
	if _, err := e.r.OpenTelegram(ctx, arg, b); !errors.Is(err, ErrOtherUser) {
		t.Fatalf("second person: %v", err)
	}
	if _, err := e.r.OpenTelegram(ctx, arg, a); !errors.Is(err, ErrTooSoon) {
		t.Fatalf("repeat: %v", err)
	}
	if err := e.r.ForgetSend(ctx, ch.ID); err != nil {
		t.Fatal(err)
	}
	again, err := e.r.OpenTelegram(ctx, arg, a)
	if err != nil {
		t.Fatalf("after a failed message: %v", err)
	}
	got, err := e.r.Verify(ctx, ch.ID, "b1", 0, again.Code, func(context.Context, pgx.Tx, *Challenge) error { return nil })
	if err != nil || got.Telegram != a {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := e.r.OpenTelegram(ctx, arg, a); !errors.Is(err, ErrGone) {
		t.Fatalf("used link: %v", err)
	}
	if _, err := e.r.OpenTelegram(ctx, "w"+NewToken(), a); !errors.Is(err, ErrGone) {
		t.Fatalf("invented link: %v", err)
	}
	var rows int
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&rows)
	if rows != 0 {
		t.Fatalf("opening the link created %d accounts", rows)
	}
}

// Код привязки и повторного подтверждения действует только в своей сессии, а
// подтвердить аккаунт может только его Telegram.
func TestChallengeBelongsToSessionAndOwner(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO accounts (account_id, telegram_id, email, email_key) VALUES (300, 300, 'owner@example.com', 'owner@example.com')`)
	ch, arg, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeReauth, Browser: "b", AccountID: 300, SessionID: 7}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.r.OpenTelegram(ctx, arg, accounts.Profile{TelegramID: 301}); !errors.Is(err, ErrOtherUser) {
		t.Fatalf("someone else's telegram: %v", err)
	}
	op, err := e.r.OpenTelegram(ctx, arg, accounts.Profile{TelegramID: 300})
	if err != nil || op.AccountEmail != "owner@example.com" {
		t.Fatalf("%+v %v", op, err)
	}
	noop := func(context.Context, pgx.Tx, *Challenge) error { return nil }
	for _, session := range []int64{0, 8} {
		if _, err := e.r.Verify(ctx, ch.ID, "b", session, op.Code, noop); !errors.Is(err, ErrGone) {
			t.Fatalf("session %d: %v", session, err)
		}
	}
	if _, err := e.r.Verify(ctx, ch.ID, "b", 7, op.Code, noop); err != nil {
		t.Fatal(err)
	}
}

func (e *authEnv) direct(browser, name string) (*Challenge, string) {
	e.t.Helper()
	ch, arg, err := e.r.StartTelegram(context.Background(), Start{Purpose: PurposeLogin, Browser: browser}, name, true)
	if err != nil {
		e.t.Fatal(err)
	}
	return ch, arg
}

// Код по введённому имени: одна просьба сайта — один код.
func TestDirectCode(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (100, 'Ivan_P'), (200, 'other')`)
	owner := accounts.Profile{TelegramID: 100, Username: "Ivan_P", FirstName: "Иван"}

	ch, _ := e.direct("b", "ivan_p")
	if !ch.Direct || ch.ResendIn(time.Now()) < 55*time.Second || !ch.ByRequest() {
		t.Fatalf("%+v", ch)
	}
	to, err := e.r.FindRecipients(ctx, ch.ID)
	if err != nil || !to.ByName || len(to.Telegram) != 1 || to.Telegram[0] != 100 {
		t.Fatalf("%+v %v", to, err)
	}
	op, err := e.r.IssueDirect(ctx, ch.ID, owner)
	if err != nil || op.Code == "" {
		t.Fatalf("%+v %v", op, err)
	}
	// Срок не сдвинулся: по нему на сайте было бы видно, что получатель нашёлся.
	if !op.ExpiresAt.Equal(ch.ExpiresAt) {
		t.Fatalf("expiry moved: %s → %s", ch.ExpiresAt, op.ExpiresAt)
	}
	// Повтор сообщения.
	if _, err := e.r.IssueDirect(ctx, ch.ID, owner); !errors.Is(err, ErrGone) {
		t.Fatalf("second code for one request: %v", err)
	}
	if _, err := e.r.FindRecipients(ctx, ch.ID); !errors.Is(err, ErrGone) {
		t.Fatalf("answered request: %v", err)
	}

	// Ещё раз — не раньше чем через минуту, и прежний код перестаёт подходить.
	if _, err := e.r.AskAgain(ctx, ch.ID, "b"); !errors.Is(err, ErrTooSoon) {
		t.Fatalf("too soon: %v", err)
	}
	e.exec(`UPDATE web_auth_challenges SET asked_at = now() - interval '61 seconds'`)
	if _, err := e.r.AskAgain(ctx, ch.ID, "another browser"); !errors.Is(err, ErrGone) {
		t.Fatalf("another browser: %v", err)
	}
	if _, err := e.r.AskAgain(ctx, ch.ID, "b"); err != nil {
		t.Fatal(err)
	}
	again, err := e.r.IssueDirect(ctx, ch.ID, owner)
	if err != nil {
		t.Fatal(err)
	}
	if again.Code != op.Code {
		if err := e.verify(ch.ID, "b", op.Code); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("previous code: %v", err)
		}
	}
	got, err := e.r.Verify(ctx, ch.ID, "b", 0, again.Code, func(context.Context, pgx.Tx, *Challenge) error { return nil })
	if err != nil || got.Telegram != owner {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := e.r.IssueDirect(ctx, ch.ID, owner); !errors.Is(err, ErrGone) {
		t.Fatalf("used request: %v", err)
	}
}

// По ответам сайта нельзя узнать, есть ли у бота пользователь с таким именем.
func TestDirectRequestHidesWhetherTheNameIsKnown(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (100, 'known_name')`)

	run := func(browser, name string) []string {
		var log []string
		note := func(step string, ch *Challenge, err error) {
			line := step + ": " + fmt.Sprint(err)
			if ch != nil {
				line += fmt.Sprintf(" left=%d resend=%t expires=%s", ch.AttemptsLeft(), ch.ResendIn(time.Now()) > 0,
					ch.ExpiresAt.Sub(ch.AskedAt).Round(time.Millisecond))
			}
			log = append(log, line)
		}
		ch, _ := e.direct(browser, name)
		bad := "000000"
		answer := func() {
			to, err := e.r.FindRecipients(ctx, ch.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range to.Telegram {
				op, err := e.r.IssueDirect(ctx, ch.ID, accounts.Profile{TelegramID: id, Username: name})
				if err != nil {
					t.Fatal(err)
				}
				bad = wrong(op.Code)
			}
		}
		answer()
		got, err := e.r.Get(ctx, ch.ID, browser)
		note("after the bot", got, err)
		verify := func() {
			got, err := e.r.Verify(ctx, ch.ID, browser, 0, bad, func(context.Context, pgx.Tx, *Challenge) error { return nil })
			note("wrong code", got, err)
		}
		verify()
		e.exec(`UPDATE web_auth_challenges SET asked_at = asked_at - interval '61 seconds', expires_at = expires_at - interval '61 seconds' WHERE id = $1`, ch.ID)
		got, err = e.r.AskAgain(ctx, ch.ID, browser)
		note("ask again", got, err)
		answer()
		for range maxAttempts {
			verify()
		}
		got, err = e.r.AskAgain(ctx, ch.ID, browser)
		note("too soon", got, err)
		return log
	}
	known, unknown := run("b1", "Known_Name"), run("b2", "nobody_at_all")
	if !slices.Equal(known, unknown) {
		t.Fatalf("answers differ:\nknown   %q\nunknown %q", known, unknown)
	}
}

func TestAskLimit(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	ch, _ := e.direct("b", "nobody_at_all")
	for i := range maxSends {
		e.exec(`UPDATE web_auth_challenges SET asked_at = now() - interval '61 seconds'`)
		_, err := e.r.AskAgain(ctx, ch.ID, "b")
		if last := i == maxSends-1; last != errors.Is(err, ErrTooMany) || (!last && err != nil) {
			t.Fatalf("repeat %d: %v", i+1, err)
		}
	}
	// У запроса со ссылкой просить некого.
	link, _, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeLogin, Browser: "b"}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.r.AskAgain(ctx, link.ID, "b"); !errors.Is(err, ErrGone) {
		t.Fatalf("request without a name: %v", err)
	}
}

// Имя введено с ошибкой и принадлежит другому: код ушёл ему, но ссылка из того
// же запроса отдаёт запрос тому, кто её открыл.
func TestLinkOverridesTheTypedName(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (100, 'me_myself'), (200, 'neighbor')`)
	me, neighbor := accounts.Profile{TelegramID: 100, Username: "me_myself"}, accounts.Profile{TelegramID: 200, Username: "neighbor"}

	ch, arg := e.direct("b", "neighbor")
	wrongOne, err := e.r.IssueDirect(ctx, ch.ID, neighbor)
	if err != nil {
		t.Fatal(err)
	}
	// Сам адресат, открыв ссылку следом, второго кода не получает.
	if _, err := e.r.OpenTelegram(ctx, arg, neighbor); !errors.Is(err, ErrTooSoon) {
		t.Fatalf("the same person: %v", err)
	}
	mine, err := e.r.OpenTelegram(ctx, arg, me)
	if err != nil {
		t.Fatalf("the link: %v", err)
	}
	// Дальше запрос принадлежит открывшему: ни сосед, ни повтор просьбы его не вернут.
	if _, err := e.r.OpenTelegram(ctx, arg, neighbor); !errors.Is(err, ErrOtherUser) {
		t.Fatalf("neighbor after the link: %v", err)
	}
	e.exec(`UPDATE web_auth_challenges SET asked_at = now() - interval '61 seconds'`)
	if _, err := e.r.AskAgain(ctx, ch.ID, "b"); err != nil {
		t.Fatal(err)
	}
	to, err := e.r.FindRecipients(ctx, ch.ID)
	if err != nil || to.ByName || len(to.Telegram) != 1 || to.Telegram[0] != 100 {
		t.Fatalf("%+v %v", to, err)
	}
	if _, err := e.r.IssueDirect(ctx, ch.ID, neighbor); !errors.Is(err, ErrOtherUser) {
		t.Fatalf("neighbor by name: %v", err)
	}
	if wrongOne.Code != mine.Code {
		if err := e.verify(ch.ID, "b", wrongOne.Code); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("neighbor's code: %v", err)
		}
	}
	got, err := e.r.Verify(ctx, ch.ID, "b", 0, mine.Code, func(context.Context, pgx.Tx, *Challenge) error { return nil })
	if err != nil || got.Telegram != me || got.ByRequest() {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestUndeliveredDirectCode(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	p := accounts.Profile{TelegramID: 100, Username: "me_myself"}
	ch, arg := e.direct("b", "me_myself")
	lost, err := e.r.IssueDirect(ctx, ch.ID, p)
	if err != nil {
		t.Fatal(err)
	}
	// Временный отказ: на ту же просьбу можно ответить снова.
	if err := e.r.Undelivered(ctx, ch.ID, true); err != nil {
		t.Fatal(err)
	}
	second, err := e.r.IssueDirect(ctx, ch.ID, p)
	if err != nil || second.Sends != 1 {
		t.Fatalf("%+v %v", second, err)
	}
	// Бот заблокирован: код не дошёл, получатель забыт, работает ссылка.
	if err := e.r.Undelivered(ctx, ch.ID, false); err != nil {
		t.Fatal(err)
	}
	for _, code := range []string{lost.Code, second.Code} {
		if err := e.verify(ch.ID, "b", code); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("undelivered code: %v", err)
		}
	}
	if _, err := e.r.FindRecipients(ctx, ch.ID); !errors.Is(err, ErrGone) {
		t.Fatalf("the same request is answered again: %v", err)
	}
	op, err := e.r.OpenTelegram(ctx, arg, p)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.verify(ch.ID, "b", op.Code); err != nil {
		t.Fatal(err)
	}
}

// Повторное подтверждение: код уходит в Telegram аккаунта и никому больше.
func TestDirectConfirmation(t *testing.T) {
	e := newAuthEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO accounts (account_id, telegram_id) VALUES (300, 300)`)
	ch, _, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeReauth, Browser: "b", AccountID: 300, SessionID: 7}, "", true)
	if err != nil {
		t.Fatal(err)
	}
	to, err := e.r.FindRecipients(ctx, ch.ID)
	if err != nil || to.ByName || len(to.Telegram) != 1 || to.Telegram[0] != 300 {
		t.Fatalf("%+v %v", to, err)
	}
	if _, err := e.r.IssueDirect(ctx, ch.ID, accounts.Profile{TelegramID: 301}); !errors.Is(err, ErrOtherUser) {
		t.Fatalf("another telegram: %v", err)
	}
	op, err := e.r.IssueDirect(ctx, ch.ID, accounts.Profile{TelegramID: 300})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.r.Verify(ctx, ch.ID, "b", 7, op.Code, func(context.Context, pgx.Tx, *Challenge) error { return nil }); err != nil {
		t.Fatal(err)
	}
}
