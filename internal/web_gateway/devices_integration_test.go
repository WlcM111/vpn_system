//go:build integration

package web_gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"vpn-platform/internal/accounts"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Устройства в кабинете, оплата мест и учёт источников — на настоящей базе и с
// настоящими обработчиками billing и подписки.

func (s *stand) device(account int64, n int, model, status string) int64 {
	s.t.Helper()
	var id int64
	if err := s.pool.QueryRow(context.Background(), `
		INSERT INTO subscription_devices (account_id, hwid_hash, status, app, app_version, os, os_version, model, added_at, last_seen_at)
		VALUES ($1, lpad(($2::int)::text, 64, 'a'), $3, 'Happ', '3.18.3', 'iOS', '18.2', $4,
		        CASE WHEN $3 = 'waiting' THEN NULL ELSE now() - make_interval(hours => 100 - $2::int) END, now())
		RETURNING id`, account, n, status, model).Scan(&id); err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (b *browser) devices() map[string]any { return b.must(b.get("/api/devices"), 200).body }

func names(view map[string]any, status string) (out []string) {
	for _, x := range view["devices"].([]any) {
		if d := x.(map[string]any); d["status"] == status {
			out = append(out, d["name"].(string))
		}
	}
	return out
}

// pay проводит оплату заказа через уведомление Platega и начисление.
func (b *browser) pay(order string) {
	s := b.s
	s.t.Helper()
	st := b.must(b.get("/api/checkout/"+order), 200)
	tx := strings.TrimPrefix(st.str("pay_url"), "https://pay.platega.test/")
	if s.pg.txs[tx] == nil {
		s.t.Fatalf("no transaction for the order %s", st.raw)
	}
	s.pg.txs[tx]["status"] = "CONFIRMED"
	if code := s.callback(tx, "CONFIRMED", st.str("amount_rub"), order, "platega-secret-value-0123456789"); code != 200 {
		s.t.Fatalf("callback %d", code)
	}
	s.waitPaid(order)
	s.deliverPayments()
}

func TestDevicesNeedASession(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	for _, r := range []reply{b.get("/api/devices"), b.post("/api/devices/disconnect", map[string]any{"id": 1}),
		b.post("/api/devices/restore", map[string]any{"id": 1}), b.post("/api/devices/renewal", map[string]any{"renew": false}),
		b.post("/api/devices/checkout", map[string]any{"extend": false})} {
		if r.status != 401 {
			t.Errorf("http %d: %s", r.status, r.raw)
		}
	}
}

// Кнопка «Убрать устройство»: место свободно, цена прежняя, действие обратимо.
// Чужое устройство не видно и не тронуть.
func TestRemoveDeviceOnTheSite(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	id := b.accountID()
	s.paidByCard(id, "p1", 30)
	var ids []int64
	for i, m := range []string{"First", "Second", "Third"} {
		ids = append(ids, s.device(id, i+1, m, "active"))
	}
	s.exec(`INSERT INTO telegram_users (telegram_id) VALUES (900)`)
	foreign := s.device(900, 1, "Foreign", "active")

	v := b.devices()
	if fmt.Sprint(names(v, "active")) != "[First Second Third]" || v["limit"] != 5.0 || v["free"] != 2.0 || v["live"] != true || v["rate"] != "29 ₽ за 30 дней" {
		t.Fatalf("devices %v", v)
	}
	if d := v["devices"].([]any)[0].(map[string]any); d["details"] != "iOS 18.2 · Happ 3.18.3" || d["code"] != "AAAA" || d["phone"] != true {
		t.Fatalf("device %v", d)
	}
	if raw := b.get("/api/devices").raw; strings.Contains(raw, "aaaaaaaa") {
		t.Fatal("the device number leaves the server")
	}

	price := func() string { return fmt.Sprint(b.devices()["plan_extra"]) }
	before := price()
	r := b.must(b.post("/api/devices/disconnect", map[string]any{"id": ids[1]}), 200)
	if fmt.Sprint(names(r.body, "active")) != "[First Third]" || fmt.Sprint(names(r.body, "blocked")) != "[Second]" || r.body["free"] != 3.0 {
		t.Fatalf("after removal %s", r.raw)
	}
	if price() != before {
		t.Fatal("removing a device changed the price")
	}
	if n := s.count(`SELECT count(*) FROM event_outbox WHERE event_type='subscription.devices_changed' AND message_key=$1`, fmt.Sprint(id)); n != 1 {
		t.Fatalf("events for the nodes %d", n)
	}
	if r := b.post("/api/devices/disconnect", map[string]any{"id": ids[1]}); r.code() != "device_state" {
		t.Fatalf("second removal %s", r.raw)
	}
	for _, path := range []string{"disconnect", "restore"} {
		if r := b.post("/api/devices/"+path, map[string]any{"id": foreign}); r.status != 404 {
			t.Fatalf("foreign device: %s", r.raw)
		}
	}
	if n := s.count(`SELECT count(*) FROM subscription_devices WHERE id=$1 AND status='active'`, foreign); n != 1 {
		t.Fatal("a foreign device was changed")
	}
	// Место занято другим — вернуть некуда.
	for i := range 3 {
		s.device(id, 10+i, "New", "active")
	}
	if r := b.post("/api/devices/restore", map[string]any{"id": ids[1]}); r.code() != "no_place" {
		t.Fatalf("restore without a place: %s", r.raw)
	}
	b.must(b.post("/api/devices/disconnect", map[string]any{"id": ids[0]}), 200)
	if r := b.must(b.post("/api/devices/restore", map[string]any{"id": ids[1]}), 200); r.body["free"] != 0.0 {
		t.Fatalf("restored %s", r.raw)
	}
	// Лишнего в запросе быть не может.
	if r := b.post("/api/devices/disconnect", map[string]any{"id": ids[1], "account_id": 900}); r.status != 400 {
		t.Fatalf("extra field: %s", r.raw)
	}
}

// Место: счёт выставляет сервер, оплата добавляет его один раз, оно входит в
// следующую оплату тарифа, а «уменьшить» убирает из неё.
func TestBuyAndDropAPlaceOnTheSite(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	id := b.accountID()

	// Без подписки и в пробный период места не продаются.
	if r := b.post("/api/devices/checkout", map[string]any{"extend": false}); r.code() != "device_state" || b.devices()["add_refusal"] != "no_subscription" {
		t.Fatalf("no subscription: %s", r.raw)
	}
	b.must(b.post("/api/trial", map[string]any{}), 200)
	if r := b.post("/api/devices/checkout", map[string]any{"extend": false}); r.code() != "device_state" || b.devices()["add_refusal"] != "trial" {
		t.Fatalf("trial: %s", r.raw)
	}

	s.paidByCard(id, "p1", 53) // 7 пробных дней + 53 = 60
	add := b.devices()["add"].(map[string]any)
	if add["rub"] != 58.0 {
		t.Fatalf("offer %v", add)
	}
	for _, body := range []map[string]any{{"extend": false, "amount": 1}, {"extend": false, "provider": "yookassa"}, {"count": 5}} {
		if r := b.post("/api/devices/checkout", body); r.status != 400 {
			t.Fatalf("client terms accepted: %v %s", body, r.raw)
		}
	}
	order := b.must(b.post("/api/devices/checkout", map[string]any{"extend": false}), 200).str("id")
	st := b.must(b.get("/api/checkout/"+order), 200)
	if st.str("kind") != "devices" || st.str("state") != "awaiting" || st.str("amount_rub") != "58" || st.body["places"] != 1.0 || st.str("places_until") == "" || st.str("plan_code") != "" {
		t.Fatalf("order %s", st.raw)
	}
	if b.devices()["limit"] != 5.0 {
		t.Fatal("the place works before the payment")
	}
	b.pay(order)
	b.pay2(order)
	if v := b.devices(); v["limit"] != 6.0 || v["extra"] != 1.0 || v["renewing"] != 1.0 {
		t.Fatalf("after payment %v", v)
	}
	if st := b.must(b.get("/api/checkout/"+order), 200); st.str("state") != "paid" || st.body["applied"] != true {
		t.Fatalf("paid order %s", st.raw)
	}
	if a := b.access(); a["days_left"] != 60.0 {
		t.Fatalf("a place changed the term: %v", a)
	}

	// Тариф теперь дороже на место, и сумму считает сервер.
	if x := b.devices()["plan_extra"].(map[string]any); x["monthly_30d"] != 29.0 || x["quarterly_90d"] != 87.0 {
		t.Fatalf("plan extra %v", x)
	}
	plan := b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if st := b.must(b.get("/api/checkout/"+plan), 200); st.str("kind") != "plan" || st.str("amount_rub") != "118" || st.body["places"] != 1.0 {
		t.Fatalf("plan with a place %s", st.raw)
	}

	// Уменьшить: место остаётся до конца срока, следующий тариф без него.
	r := b.must(b.post("/api/devices/renewal", map[string]any{"renew": false}), 200)
	if r.body["limit"] != 6.0 || r.body["renewing"] != 0.0 || r.body["leaving"] != 1.0 || r.body["plan_extra"] != nil {
		t.Fatalf("dropped %s", r.raw)
	}
	if r := b.post("/api/devices/renewal", map[string]any{"renew": false}); r.code() != "device_state" {
		t.Fatalf("second drop %s", r.raw)
	}
	plan = b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if st := b.must(b.get("/api/checkout/"+plan), 200); st.str("amount_rub") != "89" || st.body["places"] != nil {
		t.Fatalf("plan without the place %s", st.raw)
	}
	b.pay(plan)
	if v := b.devices(); v["limit"] != 6.0 || v["renewing"] != 0.0 {
		t.Fatalf("the paid place is lost early: %v", v)
	}
	if n := s.count(`SELECT count(*) FROM subscription_device_places WHERE paid_until > now() + interval '61 days'`); n != 0 {
		t.Fatal("a place out of the payment was extended")
	}

	// История показывает и место, и тариф; чужому человеку заказ не виден.
	h := b.must(b.get("/api/history"), 200)
	if !strings.Contains(h.raw, `"kind":"devices"`) || !strings.Contains(h.raw, `"places":1`) {
		t.Fatalf("history %s", h.raw)
	}
	other := s.browser()
	other.loginEmail("b@example.com")
	if r := other.get("/api/checkout/" + order); r.status != 404 {
		t.Fatalf("someone else's order: %s", r.raw)
	}
}

// pay2 — повторное уведомление об уже засчитанной оплате.
func (b *browser) pay2(order string) {
	b.s.t.Helper()
	for tx, x := range b.s.pg.txs {
		if x["payload"] == order {
			b.s.callback(tx, "CONFIRMED", "58", order, "platega-secret-value-0123456789")
		}
	}
	b.s.deliverPayments()
}

// Счёт не выставить: страница знает, что речь о месте, а не о тарифе.
func TestPlaceCheckoutRefusedByBilling(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	id := b.accountID()
	s.paidByCard(id, "p1", 30)
	s.bus.hold = true // billing ответит позже
	order := b.must(b.post("/api/devices/checkout", map[string]any{"extend": false}), 200).str("id")
	if st := b.must(b.get("/api/checkout/"+order), 200); st.str("state") != "preparing" || st.str("kind") != "devices" {
		t.Fatalf("preparing %s", st.raw)
	}
	// Подписка закончилась раньше, чем billing взялся за команду.
	s.exec(`UPDATE user_subscriptions SET expires_at = now() - interval '1 minute' WHERE telegram_id=$1`, id)
	s.bus.hold = false
	raw, _ := json.Marshal(s.bus.sent[len(s.bus.sent)-1])
	var cmd kafkacontracts.CreateDeviceCheckoutCommand
	if err := json.Unmarshal(raw, &cmd); err != nil {
		t.Fatal(err)
	}
	if err := s.bus.bill.HandleCreateDeviceCheckout(context.Background(), &cmd); err != nil {
		t.Fatal(err)
	}
	if st := b.must(b.get("/api/checkout/"+order), 200); st.str("state") != "unavailable" || st.str("kind") != "devices" {
		t.Fatalf("refused %s", st.raw)
	}
	if n := s.count(`SELECT count(*) FROM payments WHERE checkout_type='extra_device'`); n != 0 {
		t.Fatalf("invoices %d", n)
	}
}

// Страница подключения видит, что приложение получило подписку, — или почему нет.
func TestConnectStatusNamesTheDevice(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	id := b.accountID()
	s.paidByCard(id, "p1", 30)
	status := func() map[string]any { return b.must(b.post("/api/connect/status", map[string]any{}), 200).body }
	// Старый телефон работает; новый ещё ничего не сделал.
	old := s.device(id, 1, "Old", "active")
	s.exec(`UPDATE subscription_devices SET last_seen_at = now() - interval '3 hours', last_traffic_at = now() WHERE id=$1`, old)
	if st := status(); st["device"] != nil {
		t.Fatalf("an old device is reported as new: %v", st)
	}
	fresh := s.device(id, 2, "New", "active")
	if st := status(); st["device"].(map[string]any)["name"] != "New" || st["seen"] != nil {
		t.Fatalf("the new device borrows the traffic of the old one: %v", st)
	}
	s.exec(`UPDATE subscription_devices SET last_traffic_at = now() WHERE id=$1`, fresh)
	if st := status(); st["seen"] == nil {
		t.Fatalf("traffic is not seen: %v", st)
	}
	s.exec(`UPDATE subscription_devices SET status='waiting', status_reason='limit' WHERE id=$1`, fresh)
	if d := status()["device"].(map[string]any); d["status"] != "waiting" || d["reason"] != "limit" {
		t.Fatalf("refusal %v", d)
	}
}

// ---------------------------------------------------------------------------
// Откуда пришёл человек.
// ---------------------------------------------------------------------------

func (b *browser) open(path string, header map[string]string) reply {
	h := map[string]string{"Sec-Fetch-Dest": "document"}
	for k, v := range header {
		h[k] = v
	}
	return b.do(http.MethodGet, path, nil, h)
}

func (s *stand) source(account int64) (out string) {
	s.t.Helper()
	if err := s.pool.QueryRow(context.Background(), `
		SELECT COALESCE(string_agg(kind || ':' || source || ':' || campaign || CASE WHEN is_first THEN '!' ELSE '' END, ' ' ORDER BY id), '')
		FROM account_sources WHERE account_id=$1`, account).Scan(&out); err != nil {
		s.t.Fatal(err)
	}
	return out
}

func TestSiteRemembersWhereAVisitorCameFrom(t *testing.T) {
	s := newStand(t)
	for i, tc := range []struct {
		name  string
		steps func(b *browser)
		want  string
	}{
		{"tag", func(b *browser) { b.open("/?from=TG-Channel", nil) }, "link:tg-channel:!"},
		{"utm", func(b *browser) { b.open("/login?utm_source=Yandex&utm_medium=cpc&utm_campaign=winter", nil) }, "utm:yandex:winter!"},
		{"another site", func(b *browser) { b.open("/", map[string]string{"Referer": "https://www.habr.com/ru/articles/1/"}) }, "site:habr.com:!"},
		{"typed", func(b *browser) { b.open("/", nil) }, "direct::!"},
		{"own page", func(b *browser) { b.open("/help", map[string]string{"Referer": siteURL + "/"}) }, "direct::!"},
		{"no page at all", func(*browser) {}, "direct::!"},
		{"the first named one stays", func(b *browser) {
			b.open("/", nil)
			b.open("/?from=first", nil)
			b.open("/?from=second", nil)
			b.open("/", map[string]string{"Referer": "https://ya.ru/"})
		}, "link:first:!"},
		{"assets and redirects do not count", func(b *browser) {
			b.open("/assets/app-1.js?from=evil", nil)
			b.open("/no-such-page?from=evil", nil)
			b.open("/connect?from=evil", nil)
			b.open("/app/pay/x?from=evil", nil)
		}, "direct::!"},
		{"garbage", func(b *browser) { b.open("/?from="+url.QueryEscape("<script>")+"&utm_source=%00%01", nil) }, "direct::!"},
	} {
		b := s.browser()
		tc.steps(b)
		b.loginEmail(fmt.Sprintf("u%d@example.com", i))
		if got := s.source(b.accountID()); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestSourceIsWrittenOnce(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.open("/?from=ad", nil)
	b.loginEmail("a@example.com")
	id := b.accountID()
	b.must(b.post("/api/auth/logout", map[string]any{}), 200)
	b.loginEmail("a@example.com") // повторный вход из того же браузера
	if got, n := s.source(id), s.count(`SELECT touches FROM account_sources WHERE account_id=$1`, id); got != "link:ad:!" || n != 1 {
		t.Fatalf("%q touches=%d", got, n)
	}
	// Прежний аккаунт вернулся по другой рекламе: это не первый приход.
	c := s.browser()
	c.open("/?from=second", nil)
	c.loginEmail("a@example.com")
	if got := s.source(id); got != "link:ad:! link:second:" {
		t.Fatalf("%q", got)
	}
	// Telegram-аккаунт, созданный входом на сайт, помнит источник сайта.
	d := s.browser()
	d.open("/?from=blog", nil)
	d.loginTelegram("", accounts.Profile{TelegramID: 7007})
	if got := s.source(7007); got != "link:blog:!" {
		t.Fatalf("%q", got)
	}
	// Подменённая cookie не ломает вход.
	e := s.browser()
	u, _ := url.Parse(s.srv.URL)
	e.client.Jar.SetCookies(u, []*http.Cookie{{Name: cookieSource, Value: "%%%", Path: "/", Secure: true}})
	e.loginEmail("e@example.com")
	if got := s.source(e.accountID()); got != "direct::!" {
		t.Fatalf("%q", got)
	}
}

func TestBotLinkCarriesTheSource(t *testing.T) {
	s := newStand(t)
	start := func(b *browser) string {
		r := b.do(http.MethodGet, "/go/bot", nil, nil)
		u, err := url.Parse(r.header.Get("Location"))
		if r.status != 302 || err != nil || u.Host != "t.me" || u.Path != "/test_bot" || r.header.Get("Cache-Control") != "no-store" {
			t.Fatalf("redirect %d %v", r.status, r.header)
		}
		return u.Query().Get("start")
	}
	for _, tc := range []struct{ path, referer, want string }{
		{"/?from=ad", "", "s_ad"}, {"/?ref=abcdefgh", "", "ref_abcdefgh"},
	} {
		b := s.browser()
		b.open(tc.path, map[string]string{"Referer": tc.referer})
		if got := start(b); got != tc.want {
			t.Errorf("%s: %q", tc.path, got)
		}
	}
	b := s.browser()
	b.open("/", map[string]string{"Referer": "https://habr.com/x"})
	if got := start(b); !strings.HasPrefix(got, "v_") || len(got) > 64 {
		t.Errorf("site: %q", got)
	}
	if got := start(s.browser()); !strings.HasPrefix(got, "v_") {
		t.Errorf("no visit: %q", got)
	}
}

func TestVisitsAreCountedByDay(t *testing.T) {
	s := newStand(t)
	for range 3 {
		b := s.browser()
		for range 4 { // тот же человек обновляет страницу
			b.open("/?from=ad", nil)
		}
	}
	s.browser().open("/", nil)
	bot := s.browser()
	bot.do(http.MethodGet, "/?from=ad", nil, map[string]string{"User-Agent": "Mozilla/5.0 (compatible; YandexBot/3.0)"})
	s.app.flushVisits(context.Background())
	s.browser().open("/?from=ad", nil)
	s.app.flushVisits(context.Background())
	if n := s.count(`SELECT visits FROM source_visits WHERE kind='link' AND source='ad'`); n != 4 {
		t.Fatalf("visits %d, want 4", n)
	}
	if n := s.count(`SELECT visits FROM source_visits WHERE kind='direct'`); n != 1 {
		t.Fatalf("direct visits %d", n)
	}
	// Выдуманными метками таблицу не раздуть.
	for i := range 1200 {
		s.browser().open(fmt.Sprintf("/?from=x%d", i), nil)
	}
	s.app.flushVisits(context.Background())
	if rows, other := s.count(`SELECT count(*) FROM source_visits`), s.count(`SELECT visits FROM source_visits WHERE kind='other'`); rows > 1001 || other < 199 {
		t.Fatalf("rows %d other %d", rows, other)
	}
}
