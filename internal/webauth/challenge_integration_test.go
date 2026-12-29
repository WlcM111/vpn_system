//go:build integration

package webauth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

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
		ch, arg, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeLogin, Browser: browser, ClientLabel: "Chrome, Windows"}, "old_name")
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
	ch, arg, err := e.r.StartTelegram(ctx, Start{Purpose: PurposeReauth, Browser: "b", AccountID: 300, SessionID: 7}, "")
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
