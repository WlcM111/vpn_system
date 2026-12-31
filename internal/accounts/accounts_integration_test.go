//go:build integration

package accounts

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vpn-platform/internal/common/testdb"
)

func mustEmail(t *testing.T, s string) Email {
	t.Helper()
	e, err := ParseEmail(s)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func inTx[T any](t *testing.T, pool *pgxpool.Pool, fn func(tx pgx.Tx) (T, error)) T {
	t.Helper()
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	v, err := fn(tx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	return v
}

func loginTelegram(t *testing.T, pool *pgxpool.Pool, p Profile) *Account {
	return inTx(t, pool, func(tx pgx.Tx) (*Account, error) {
		a, _, err := LoginTelegramTx(context.Background(), tx, p)
		return a, err
	})
}

func loginEmail(t *testing.T, pool *pgxpool.Pool, s string) *Account {
	return inTx(t, pool, func(tx pgx.Tx) (*Account, error) {
		a, _, err := LoginEmailTx(context.Background(), tx, mustEmail(t, s))
		return a, err
	})
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// giveAccess выдаёт аккаунту действующую подписку.
func giveAccess(t *testing.T, pool *pgxpool.Pool, id int64) {
	exec(t, pool, `INSERT INTO user_subscriptions (telegram_id, status, started_at, expires_at)
		VALUES ($1, 'active', now(), now() + interval '30 days')`, id)
}

// Переход существующей базы: номера, подписки и ссылки не меняются.
func TestMigrationKeepsExistingUsers(t *testing.T) {
	pool := testdb.Empty(t)
	for _, s := range []string{"platform", "billing-service", "tg-bot-gateway"} {
		testdb.Apply(t, pool, s, "")
	}
	testdb.Apply(t, pool, "user-subscription-service", "0011")
	exec(t, pool, `INSERT INTO telegram_users (telegram_id, username) VALUES (11, 'anna'), (12, NULL), (13, 'petr')`)
	exec(t, pool, `INSERT INTO user_subscriptions (telegram_id, status, trial_used, expires_at) VALUES
		(11, 'active', true, now() + interval '40 days'), (12, 'expired', true, now() - interval '5 days')`)
	exec(t, pool, `INSERT INTO subscription_tokens (telegram_id, token) VALUES (11, 'token-11')`)
	exec(t, pool, `INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key)
		VALUES ('open', 11, 'subscription_purchase', 'pending', 89, 'RUB', 'k')`)

	snapshot := func() string {
		var s string
		if err := pool.QueryRow(context.Background(), `
			SELECT (SELECT string_agg(telegram_id || status || expires_at, ';' ORDER BY telegram_id) FROM user_subscriptions)
			    || (SELECT string_agg(telegram_id || token, ';') FROM subscription_tokens)
			    || (SELECT string_agg(order_id || telegram_id || status, ';') FROM payments)`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := snapshot()
	for range 2 { // повторный прогон безопасен
		testdb.Apply(t, pool, "user-subscription-service", "")
	}
	if after := snapshot(); after != before {
		t.Fatalf("data changed:\n%s\n%s", before, after)
	}
	if n := count(t, pool, `SELECT count(*) FROM accounts WHERE account_id = telegram_id`); n != 3 {
		t.Fatalf("accounts %d, want 3", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM trial_claims WHERE claim_key IN ('tg:11','tg:12')`); n != 2 {
		t.Fatalf("trial claims %d", n)
	}
	// Прежняя версия сервисов (до выкатки или после отката) создаёт
	// пользователя и подписку теми же запросами.
	exec(t, pool, `INSERT INTO telegram_users (telegram_id, username) VALUES (14, 'new') ON CONFLICT (telegram_id) DO UPDATE SET username = EXCLUDED.username`)
	exec(t, pool, `INSERT INTO user_subscriptions (telegram_id) VALUES (14) ON CONFLICT DO NOTHING`)
	if n := count(t, pool, `SELECT count(*) FROM accounts WHERE account_id = 14 AND telegram_id = 14`); n != 1 {
		t.Fatal("old code path did not create an account")
	}
}

// У A в базе старое имя, в Telegram новое. Старое имя занял B. Аккаунт
// определяет только подтверждённый ID — в любом порядке входа.
func TestUsernameReuseNeverOpensAnotherAccount(t *testing.T) {
	for _, order := range []string{"A first", "B first"} {
		t.Run(order, func(t *testing.T) {
			pool := testdb.New(t)
			const idA, idB = 1001, 1002
			exec(t, pool, `INSERT INTO telegram_users (telegram_id, username) VALUES ($1, 'house_fan')`, idA)
			giveAccess(t, pool, idA)

			a := Profile{TelegramID: idA, Username: "new_name"}
			b := Profile{TelegramID: idB, Username: "house_fan"}
			var accA, accB *Account
			if order == "A first" {
				accA, accB = loginTelegram(t, pool, a), loginTelegram(t, pool, b)
			} else {
				accB, accA = loginTelegram(t, pool, b), loginTelegram(t, pool, a)
			}
			if accA.ID != idA || accB.ID != idB {
				t.Fatalf("accounts A=%d B=%d", accA.ID, accB.ID)
			}
			if n := count(t, pool, `SELECT count(*) FROM user_subscriptions WHERE telegram_id=$1 AND status='active'`, idA); n != 1 {
				t.Fatal("A lost the subscription")
			}
			if n := count(t, pool, `SELECT count(*) FROM user_subscriptions WHERE telegram_id=$1`, idB); n != 0 {
				t.Fatal("B got someone's subscription")
			}
			var nameA, nameB string
			_ = pool.QueryRow(context.Background(), `SELECT username FROM telegram_users WHERE telegram_id=$1`, idA).Scan(&nameA)
			_ = pool.QueryRow(context.Background(), `SELECT username FROM telegram_users WHERE telegram_id=$1`, idB).Scan(&nameB)
			if nameA != "new_name" || nameB != "house_fan" {
				t.Fatalf("names %q %q", nameA, nameB)
			}
			// Имя удалено: вход остаётся, имени больше нет.
			if acc := loginTelegram(t, pool, Profile{TelegramID: idA}); acc.ID != idA {
				t.Fatalf("login without a username: %d", acc.ID)
			}
			if n := count(t, pool, `SELECT count(*) FROM telegram_users WHERE telegram_id=$1 AND username IS NULL`, idA); n != 1 {
				t.Fatal("removed username is still stored")
			}
		})
	}
}

func TestLoginEmailIsOneAccount(t *testing.T) {
	pool := testdb.New(t)
	first := loginEmail(t, pool, "Anna@Example.com")
	if !IsWebID(first.ID) || first.HasTelegram() || IsTelegramID(first.ID) {
		t.Fatalf("web account %+v", first)
	}
	if again := loginEmail(t, pool, "anna@example.COM"); again.ID != first.ID {
		t.Fatalf("second login created another account: %d %d", first.ID, again.ID)
	}
	if other := loginEmail(t, pool, "anna+1@example.com"); other.ID == first.ID {
		t.Fatal("an alias must not open the main mailbox account")
	}
	var wg sync.WaitGroup
	ids := make([]int64, 8)
	for i := range ids {
		wg.Go(func() {
			tx, err := pool.Begin(context.Background())
			if err != nil {
				return
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			if a, _, err := LoginEmailTx(context.Background(), tx, Email{Address: "race@example.com", Key: "race@example.com"}); err == nil {
				ids[i] = a.ID
				_ = tx.Commit(context.Background())
			}
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id == 0 || id != ids[0] {
			t.Fatalf("parallel logins: %v", ids)
		}
	}
}

// refuse — сложить права нельзя. Как они складываются, проверяет internal/merge.
func refuse(_ context.Context, _ pgx.Tx, current, other *Account) (*Merged, error) {
	return &Merged{To: current.ID, From: other.ID, Refusal: "test"}, nil
}

func TestLinkOutcomes(t *testing.T) {
	ctx := context.Background()
	link := func(t *testing.T, pool *pgxpool.Pool, acc int64, tg int64) LinkResult {
		t.Helper()
		res, err := LinkTelegram(ctx, pool, acc, Profile{TelegramID: tg, Username: "u"}, refuse)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	t.Run("free telegram, repeat is safe", func(t *testing.T) {
		pool := testdb.New(t)
		repo := NewRepository(pool)
		web := loginEmail(t, pool, "a@example.com")
		giveAccess(t, pool, web.ID)
		if res := link(t, pool, web.ID, 21); res.Outcome != OutcomeLinked || res.AccountID != web.ID {
			t.Fatalf("%+v", res)
		}
		if res := link(t, pool, web.ID, 21); res.Outcome != OutcomeAlready {
			t.Fatalf("repeat %+v", res)
		}
		// Бот видит тот же аккаунт.
		if id, err := repo.ResolveTelegram(ctx, 21); err != nil || id != web.ID {
			t.Fatalf("resolve %d %v", id, err)
		}
		if chat, ok, err := repo.ChatID(ctx, web.ID); err != nil || !ok || chat != 21 {
			t.Fatalf("chat %d %v %v", chat, ok, err)
		}
		if acc := loginTelegram(t, pool, Profile{TelegramID: 21}); acc.ID != web.ID {
			t.Fatalf("telegram login opened %d", acc.ID)
		}
		// Второй Telegram к тому же аккаунту не привязывается.
		if res := link(t, pool, web.ID, 22); res.Outcome != OutcomeOccupied {
			t.Fatalf("second telegram %+v", res)
		}
	})

	t.Run("empty bot account is absorbed", func(t *testing.T) {
		pool := testdb.New(t)
		loginTelegram(t, pool, Profile{TelegramID: 31})
		exec(t, pool, `INSERT INTO referral_codes (telegram_id, code) VALUES (31, 'code31')`)
		web := loginEmail(t, pool, "b@example.com")
		giveAccess(t, pool, web.ID)
		if res := link(t, pool, web.ID, 31); res.Outcome != OutcomeMerged || res.AccountID != web.ID {
			t.Fatalf("%+v", res)
		}
		if n := count(t, pool, `SELECT count(*) FROM referral_codes WHERE telegram_id=$1 AND code='code31'`, web.ID); n != 1 {
			t.Fatal("invite link of the absorbed account is lost")
		}
		if n := count(t, pool, `SELECT count(*) FROM accounts WHERE account_id=31 AND merged_into=$1 AND telegram_id IS NULL`, web.ID); n != 1 {
			t.Fatal("absorbed account keeps an identity")
		}
		got := inTx(t, pool, func(tx pgx.Tx) (int64, error) { return EnsureTx(ctx, tx, 31) })
		if got != web.ID {
			t.Fatalf("commands for the old number go to %d", got)
		}
	})

	t.Run("empty web account joins the bot account", func(t *testing.T) {
		pool := testdb.New(t)
		loginTelegram(t, pool, Profile{TelegramID: 41})
		giveAccess(t, pool, 41)
		web := loginEmail(t, pool, "c@example.com")
		if res := link(t, pool, web.ID, 41); res.Outcome != OutcomeMerged || res.AccountID != 41 {
			t.Fatalf("%+v", res)
		}
		if acc := loginEmail(t, pool, "c@example.com"); acc.ID != 41 || acc.TelegramID != 41 {
			t.Fatalf("email login %+v", acc)
		}
	})

	t.Run("two accounts with rights stay unchanged", func(t *testing.T) {
		pool := testdb.New(t)
		loginTelegram(t, pool, Profile{TelegramID: 51})
		giveAccess(t, pool, 51)
		web := loginEmail(t, pool, "d@example.com")
		giveAccess(t, pool, web.ID)
		for range 2 {
			if res := link(t, pool, web.ID, 51); res.Outcome != OutcomeConflict {
				t.Fatalf("%+v", res)
			}
		}
		if res, err := LinkEmail(ctx, pool, 51, mustEmail(t, "d@example.com"), refuse); err != nil || res.Outcome != OutcomeConflict {
			t.Fatalf("other direction %+v %v", res, err)
		}
		if n := count(t, pool, `SELECT count(*) FROM accounts WHERE merged_into IS NULL AND ((account_id=51 AND telegram_id=51 AND email IS NULL) OR (account_id=$1 AND telegram_id IS NULL AND email_key='d@example.com'))`, web.ID); n != 2 {
			t.Fatal("an account was changed by a conflict")
		}
		if n := count(t, pool, `SELECT attempts FROM account_link_conflicts WHERE identity='telegram'`); n != 2 {
			t.Fatalf("attempts %d", n)
		}
		if n := count(t, pool, `SELECT count(*) FROM user_subscriptions WHERE status='active'`); n != 2 {
			t.Fatal("a subscription was lost")
		}
	})

	t.Run("paid order is a right even without a subscription", func(t *testing.T) {
		pool := testdb.New(t)
		loginTelegram(t, pool, Profile{TelegramID: 61})
		exec(t, pool, `INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key, paid_at)
			VALUES ('o', 61, 'subscription_purchase', 'succeeded', 89, 'RUB', 'k', now())`)
		web := loginEmail(t, pool, "e@example.com")
		giveAccess(t, pool, web.ID)
		if res := link(t, pool, web.ID, 61); res.Outcome != OutcomeConflict {
			t.Fatalf("%+v", res)
		}
	})

	t.Run("one telegram for two web accounts at once", func(t *testing.T) {
		pool := testdb.New(t)
		a, b := loginEmail(t, pool, "x@example.com"), loginEmail(t, pool, "y@example.com")
		giveAccess(t, pool, a.ID)
		giveAccess(t, pool, b.ID)
		var wg sync.WaitGroup
		res := make([]LinkResult, 8)
		for i := range res {
			id := a.ID
			if i%2 == 1 {
				id = b.ID
			}
			wg.Go(func() { res[i], _ = LinkTelegram(ctx, pool, id, Profile{TelegramID: 71}, refuse) })
		}
		wg.Wait()
		if n := count(t, pool, `SELECT count(*) FROM accounts WHERE telegram_id=71`); n != 1 {
			t.Fatalf("telegram belongs to %d accounts", n)
		}
		linked, conflicts := 0, 0
		for _, r := range res {
			switch r.Outcome {
			case OutcomeLinked:
				linked++
			case OutcomeConflict:
				conflicts++
			}
		}
		if linked != 1 || conflicts != 4 {
			t.Fatalf("outcomes %+v", res)
		}
	})

	// Встречные привязки одной пары не блокируют друг друга.
	t.Run("opposite links do not deadlock", func(t *testing.T) {
		pool := testdb.New(t)
		loginTelegram(t, pool, Profile{TelegramID: 81})
		giveAccess(t, pool, 81)
		web := loginEmail(t, pool, "z@example.com")
		var wg sync.WaitGroup
		errs := make([]error, 6)
		for i := range errs {
			wg.Go(func() {
				if i%2 == 0 {
					_, errs[i] = LinkTelegram(ctx, pool, web.ID, Profile{TelegramID: 81}, refuse)
				} else {
					_, errs[i] = LinkEmail(ctx, pool, 81, Email{Address: "z@example.com", Key: "z@example.com"}, refuse)
				}
			})
		}
		wg.Wait()
		if n := count(t, pool, `SELECT count(*) FROM accounts WHERE telegram_id=81 AND email_key='z@example.com' AND account_id=81`); n != 1 {
			t.Fatalf("accounts are not joined: %v", errs)
		}
	})
}

// База не принимает неоднозначных и выдуманных признаков.
func TestStorageRejectsInvalidIdentities(t *testing.T) {
	pool := testdb.New(t)
	loginTelegram(t, pool, Profile{TelegramID: 91})
	for name, sql := range map[string]string{
		"second account for a telegram id": `INSERT INTO accounts (account_id, telegram_id) VALUES (9191, 91)`,
		"telegram id out of range":         `INSERT INTO accounts (account_id, telegram_id) VALUES (92, 4503599627370497)`,
		"account without any identity":     `INSERT INTO accounts (account_id) VALUES (93)`,
		"email without a key":              `INSERT INTO accounts (account_id, email) VALUES (94, 'a@b.ru')`,
	} {
		if _, err := pool.Exec(context.Background(), sql); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := NewRepository(pool).SetTips(context.Background(), 12345, false); err == nil {
		t.Error("tips of a missing account")
	}
}
