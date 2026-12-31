//go:build integration

package vpn_orchestrator

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"vpn-platform/internal/accounts"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/merge"

	"github.com/jackc/pgx/v5"
)

// Объединение глазами приложений и узлов: ключи прежние, обе ссылки работают,
// срок общий, расход складывается, а у закрытого аккаунта ничего не остаётся.
func TestMergedAccountsShareNodes(t *testing.T) {
	b := newBench(t)
	b.svc.cfg.CDNQuota = CDNQuotaPolicy{Enabled: true, LimitBytes: 1 << 40}
	b.exec(`INSERT INTO vpn_cdn_endpoints (cdn_key, server_key, address, inbound_tag) VALUES ('us-cdn', $1, 'cdn.example', 'cdn-in')`, benchUS)

	// Платный аккаунт бота и бесплатный с сайта.
	b.subscribe(1, "active", 30*24*time.Hour, 4)
	b.exec(`INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until) VALUES (1, 'paid', 'p1', 30, now(), now() + interval '30 days')`)
	web := int64(b.count(`INSERT INTO accounts (account_id, email, email_key) VALUES (nextval('account_id_seq'), 'a@b.ru', 'a@b.ru') RETURNING account_id`))
	b.exec(`INSERT INTO user_subscriptions (telegram_id, status, country_code, expires_at, access_rev) VALUES ($1, 'active', 'LT', now() + interval '5 days', 9)`, web)
	b.exec(`DELETE FROM subscription_devices`)
	bot, site := b.token(1), b.token(web)
	first, _ := links(t, b.refresh(bot, phone(1)))
	second, _ := links(t, b.refresh(site, phone(2)))
	double, _ := links(t, b.refresh(bot, phone(3))) // телефон 3 добавил обе ссылки
	doubled, _ := links(t, b.refresh(site, phone(3)))
	b.deliver()

	traffic := func(accountID int64, uuidOf map[string]bool, at time.Time, bytes int64) {
		var email string
		if err := b.pool.QueryRow(b.ctx, `SELECT email FROM vpn_device_credentials WHERE vless_uuid = ANY($1) AND node_id = $2`, keysOf(uuidOf), benchUS).Scan(&email); err != nil {
			t.Fatal(err)
		}
		item := key(accountID, cdnEmail(email), bytes, bytes*2)
		item.InboundTag = "cdn-in"
		b.trafficReport(at, nil, item)
	}
	traffic(1, first, time.Now().Add(-2*time.Minute), 100)
	traffic(web, second, time.Now().Add(-time.Minute), 7)

	res, err := accounts.LinkEmail(b.ctx, b.pool, 1, accounts.Email{Address: "a@b.ru", Key: "a@b.ru"}, merge.Accounts)
	if err != nil || res.Outcome != accounts.OutcomeMerged || res.AccountID != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	// До события обе ссылки уже ведут к общей подписке с теми же ключами.
	if got, _ := links(t, b.refresh(site, phone(2))); !reflect.DeepEqual(got, second) {
		t.Fatalf("ссылка сайта сразу после объединения: %v, было %v", got, second)
	}

	var event kafkacontracts.SubscriptionMergedEvent
	var payload []byte
	if err := b.pool.QueryRow(b.ctx, `SELECT payload FROM event_outbox WHERE event_type = 'subscription.merged'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}
	for range 2 { // повторная доставка
		b.inTx(func(tx pgx.Tx) error { return b.svc.ApplyMerged(b.ctx, tx, &event) })
	}
	b.deliver()

	// Телефон, на котором были обе ссылки, остался с одним набором ключей.
	want := map[string]bool{}
	third := double
	if got, _ := links(t, b.refresh(site, phone(3))); !reflect.DeepEqual(got, double) {
		third = doubled
	}
	for _, set := range []map[string]bool{first, second, third} {
		for u := range set {
			want[u] = true
		}
	}
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("на узлах %d ключей, ожидалось %d", len(got), len(want))
	}
	for _, n := range b.nodes {
		if got := n.users(); !reflect.DeepEqual(got, []int64{1}) {
			t.Fatalf("%s считает ключи принадлежащими %v", n.nodeID, got)
		}
	}
	for _, link := range []string{bot, site} {
		if got, _ := links(t, b.refresh(link, phone(1))); !reflect.DeepEqual(got, first) {
			t.Fatalf("ссылка %s ведёт не туда: %v", link, got)
		}
	}
	if up, down, err := b.svc.repo.SumCDNUsageForUser(b.ctx, 1); err != nil || up != 107 || down != 214 {
		t.Fatalf("расход CDN %d/%d %v", up, down, err)
	}
	if u := b.userTraffic(1); u.up != 107 || u.down != 214 || b.count(`SELECT count(*) FROM vpn_user_traffic_node WHERE telegram_id = $1`, web) != 0 {
		t.Fatalf("трафик %+v", u)
	}
	b.tenMinutesLater()
	b.wantIdle("после объединения")

	// Опоздавшие события закрытого аккаунта ничего не снимают и не выдают.
	until := time.Now().Add(24 * time.Hour)
	b.inTx(func(tx pgx.Tx) error {
		if err := b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: web, SuspendedAt: time.Now(), AccessRev: 9}); err != nil {
			return err
		}
		return b.svc.ApplyActivated(b.ctx, tx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: web, ActiveUntil: until, ActivatedAt: time.Now(), AccessRev: 9})
	})
	b.deliver()
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, want) {
		t.Fatal("событие закрытого аккаунта изменило ключи")
	}

	// Общая подписка закончилась — снято всё.
	b.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now(), access_rev = access_rev + 1 WHERE telegram_id = 1`)
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: 1, SuspendedAt: time.Now(), AccessRev: 11})
	})
	b.deliver()
	if n := len(b.nodeUUIDs()); n != 0 {
		t.Fatalf("после окончания осталось ключей: %d", n)
	}
}

func keysOf(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
