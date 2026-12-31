//go:build integration

package web_gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/billing"
	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/user_subscription"
	"vpn-platform/internal/webauth"
)

// ============================================================================
// API сайта на настоящей базе и настоящих сервисах подписки и оплаты. Подменены
// только Kafka (команды и события передаются напрямую), почта и Platega.
// ============================================================================

const (
	siteURL    = "https://house.example"
	merchantID = "1a021d91-9b26-4762-b303-5d4aac74e921"
)

type stand struct {
	t    *testing.T
	pool *pgxpool.Pool
	app  *App
	srv  *httptest.Server
	mail *fakeMail
	bus  *fakeBus
	pg   *fakePlatega
	bill *http.ServeMux
}

type fakeMail struct {
	mu      sync.Mutex
	letters []letter
	err     error
}

func (m *fakeMail) Send(_ context.Context, l letter) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.letters = append(m.letters, l)
	return nil
}

var mailCodeRe = regexp.MustCompile(`Код: (\d{6})`)

func (m *fakeMail) code(t *testing.T) string {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.letters) == 0 {
		t.Fatal("no letters")
	}
	return mailCodeRe.FindStringSubmatch(m.letters[len(m.letters)-1].Text)[1]
}

// fakeBus выполняет команды настоящими обработчиками и отмечает их так же, как
// консьюмер Kafka (processed_messages).
type fakeBus struct {
	t    *testing.T
	mu   sync.Mutex
	pool *pgxpool.Pool
	subs *user_subscription.Service
	bill *billing.Service
	sent []map[string]any
	err  error
	hold bool // принять команду, но не выполнять
}

func (b *fakeBus) PublishJSON(ctx context.Context, topic, key string, v any) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	raw, _ := json.Marshal(v)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	m["_topic"], m["_key"] = topic, key
	b.sent = append(b.sent, m)
	if b.hold {
		return nil
	}
	if n, ok := v.(*kafkacontracts.TgNotification); ok {
		if n.SiteRequest == "" || topic != commonkafka.TopicTgNotifications {
			b.t.Errorf("unexpected notification %s to %s", raw, topic)
		}
		return nil // за бота отвечает stand.answer
	}
	var err error
	switch cmd := v.(type) {
	case *kafkacontracts.StartTrialCommand:
		err = b.subs.HandleStartTrial(ctx, cmd)
	case *kafkacontracts.RotateTokenCommand:
		err = b.subs.HandleRotateToken(ctx, cmd)
	case *kafkacontracts.ReferralRedeemCommand:
		err = b.subs.HandleReferralRedeem(ctx, cmd)
	case *kafkacontracts.ReferralAttributeCommand:
		err = b.subs.HandleReferralAttribute(ctx, cmd)
	case *kafkacontracts.CreateSubscriptionCheckoutCommand:
		err = b.bill.HandleCreateSubscriptionCheckout(ctx, cmd)
	case *kafkacontracts.CreateDeviceCheckoutCommand:
		err = b.bill.HandleCreateDeviceCheckout(ctx, cmd)
	default:
		b.t.Errorf("unexpected command %T", v)
	}
	if err != nil {
		b.t.Errorf("handle %T: %v", v, err)
	}
	source := "user-subscription-service"
	if topic == commonkafka.TopicBillingCommands {
		source = "billing-service"
	}
	return pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		_, err := outbox.MarkProcessed(ctx, tx, source, m["command_id"].(string), fmt.Sprintf("%T", v))
		return err
	})
}

// deliverPayments передаёт подписке события об оплате из outbox.
func (s *stand) deliverPayments() {
	s.t.Helper()
	rows, err := s.pool.Query(context.Background(), `SELECT payload FROM event_outbox WHERE event_type='billing.payment_succeeded' ORDER BY id`)
	if err != nil {
		s.t.Fatal(err)
	}
	var events []kafkacontracts.BillingPaymentSucceededEvent
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			s.t.Fatal(err)
		}
		var e kafkacontracts.BillingPaymentSucceededEvent
		if err := json.Unmarshal(raw, &e); err != nil {
			s.t.Fatal(err)
		}
		events = append(events, e)
	}
	for i := range events {
		for range 2 { // повторная доставка
			if err := s.bus.subs.HandleBillingPaymentSucceeded(context.Background(), &events[i]); err != nil {
				s.t.Fatal(err)
			}
		}
	}
}

type fakePlatega struct {
	mu   sync.Mutex
	srv  *httptest.Server
	txs  map[string]map[string]any
	last map[string]any
	fail bool
}

func newFakePlatega(t *testing.T) *fakePlatega {
	p := &fakePlatega{txs: map[string]map[string]any{}}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if r.Method == http.MethodPost {
			if p.fail {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"code":"VALIDATION","message":"bad"}`)
				return
			}
			dec := json.NewDecoder(r.Body)
			dec.UseNumber()
			var body map[string]any
			_ = dec.Decode(&body)
			p.last = body
			id := fmt.Sprintf("00000000-0000-4000-8000-%012d", len(p.txs)+1)
			pd := body["paymentDetails"].(map[string]any)
			p.txs[id] = map[string]any{"id": id, "status": "PENDING", "paymentDetails": pd, "payload": body["payload"]}
			_, _ = fmt.Fprintf(w, `{"transactionId":%q,"redirect":"https://pay.platega.test/%s","status":"PENDING","expiresIn":"00:15:00","merchantId":%q}`, id, id, merchantID)
			return
		}
		tx, ok := p.txs[strings.TrimPrefix(r.URL.Path, "/transaction/")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(tx)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

// pages — минимальная сборка сайта для тестов сервера.
func writeSite(t *testing.T) string {
	dir := t.TempDir()
	files := map[string]string{
		"assets/app-1.js": "console.log(1)", "assets/app-1.js.br": "BR", "assets/app-1.js.gz": "GZ", "robots.txt": "User-agent: *",
		"logo-mail.png": "PNG",
	}
	for _, p := range []string{"home", "login", "help", "apple-region", "connect", "legal", "app", "404"} {
		page := `<!doctype html><title>` + p + ` {{document}}</title><script type="application/json" id="hv-data">{{data}}</script><b>{{price:monthly_30d}}</b>`
		files["pages/"+p+".html"] = page
		files["pages/promo/"+p+".html"] = page + `<i>{{promo:title}}: {{promo:offer}} {{promo:until}}. {{promo:note}} +{{promo:monthly_30d}}/{{promo:quarterly_90d}}/{{promo:semiannual_180d}}/{{promo:annual_360d}}</i>`
	}
	for name, body := range files {
		if !strings.HasSuffix(name, "/legal.html") {
			body = strings.ReplaceAll(body, " {{document}}", "")
		} else {
			body = strings.ReplaceAll(body, "{{document}}", "{{document_title}}")
		}
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func newStand(t *testing.T) *stand {
	pg := newFakePlatega(t)
	for k, v := range map[string]string{
		"WEB_PUBLIC_URL": siteURL, "HOUSE_WEB_SECRET": strings.Repeat("ab", 32), "WEB_BOT_USERNAME": "test_bot",
		"SUBSCRIPTION_PUBLIC_BASE_URL": "https://sub.example/sub/", "SUPPORT_EMAIL": "help@example.com", "SUPPORT_TELEGRAM": "@help_desk",
		"WEB_STATIC_DIR": writeSite(t), "MAIL_API_KEY": "mail-key", "MAIL_FROM": "no-reply@example.com",
		"PLATEGA_ENABLED": "true", "PLATEGA_MERCHANT_ID": merchantID, "PLATEGA_SECRET": "platega-secret-value-0123456789",
		"PLATEGA_API_BASE": pg.srv.URL, "PLATEGA_ALLOW_INSECURE_BASE": "true", "PLATEGA_RETURN_URL": "https://t.me/test_bot",
		"YOOKASSA_SHOP_ID": "shop", "YOOKASSA_SECRET_KEY": "secret", "YOOKASSA_API_BASE": "http://127.0.0.1:1", "TRIAL_DAYS": "7",
	} {
		t.Setenv(k, v)
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	pool := testdb.New(t)
	bill := billing.NewService(billing.NewRepository(pool), nil)
	bus := &fakeBus{t: t, pool: pool, bill: bill,
		subs: user_subscription.NewService(user_subscription.NewRepository(pool), "https://sub.example/sub/", "LT")}
	app, err := New(cfg, pool, bus)
	if err != nil {
		t.Fatal(err)
	}
	mail := &fakeMail{}
	app.mail = mail
	s := &stand{t: t, pool: pool, app: app, mail: mail, bus: bus, pg: pg, bill: http.NewServeMux()}
	billing.NewHTTPHandlers(bill).Register(s.bill)
	s.srv = httptest.NewTLSServer(app.Handler())
	t.Cleanup(s.srv.Close)
	return s
}

func (s *stand) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.pool.Exec(context.Background(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stand) count(sql string, args ...any) int {
	s.t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// ---------------------------------------------------------------------------
// Браузер.
// ---------------------------------------------------------------------------

type browser struct {
	s      *stand
	client *http.Client
	ip     string
	header map[string]string
}

var browserIP int

func (s *stand) browser() *browser {
	jar, _ := cookiejar.New(nil)
	c := s.srv.Client()
	browserIP++
	return &browser{s: s, ip: fmt.Sprintf("203.0.%d.7", browserIP%250), client: &http.Client{Transport: c.Transport, Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

type reply struct {
	status int
	body   map[string]any
	raw    string
	header http.Header
}

func (r reply) code() string {
	e, _ := r.body["error"].(map[string]any)
	c, _ := e["code"].(string)
	return c
}

func (r reply) str(key string) string { v, _ := r.body[key].(string); return v }

func (b *browser) do(method, path string, body any, header map[string]string) reply {
	b.s.t.Helper()
	var rd io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, b.s.srv.URL+path, rd)
	if err != nil {
		b.s.t.Fatal(err)
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0 Safari/537.36")
	req.Header.Set("X-Real-IP", b.ip)
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", siteURL)
		req.Header.Set("X-House-Request", "1")
	}
	for k, v := range header {
		if v == "" {
			req.Header.Del(k)
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		b.s.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	out := reply{status: resp.StatusCode, raw: string(raw), header: resp.Header}
	_ = json.Unmarshal(raw, &out.body)
	return out
}

func (b *browser) get(path string) reply         { return b.do(http.MethodGet, path, nil, nil) }
func (b *browser) post(path string, v any) reply { return b.do(http.MethodPost, path, v, nil) }
func (b *browser) must(r reply, status int) reply {
	b.s.t.Helper()
	if r.status != status {
		b.s.t.Fatalf("http %d (%s), want %d: %s", r.status, r.code(), status, r.raw)
	}
	return r
}

func (b *browser) cookie(name string) string {
	u, _ := url.Parse(b.s.srv.URL)
	for _, c := range b.client.Jar.Cookies(u) {
		if c.Name == name {
			return c.Value
		}
	}
	return ""
}

func (b *browser) loginEmail(email string) reply {
	b.s.t.Helper()
	ch := b.must(b.post("/api/auth/email/start", map[string]any{"email": email}), 200)
	return b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": b.s.mail.code(b.s.t)}), 200)
}

// bot открывает ссылку на бота от имени пользователя Telegram и возвращает код.
func (s *stand) bot(botURL string, p accounts.Profile) (string, error) {
	u, err := url.Parse(botURL)
	if err != nil {
		s.t.Fatal(err)
	}
	op, err := s.app.auth.OpenTelegram(context.Background(), u.Query().Get("start"), p)
	if err != nil {
		return "", err
	}
	return op.Code, nil
}

// answer отвечает за бота на последнюю просьбу сайта прислать код. names —
// нынешние имена в Telegram. Пустой код — отправить некому.
func (s *stand) answer(names map[int64]string) (code string) {
	s.t.Helper()
	ctx := context.Background()
	last := s.bus.sent[len(s.bus.sent)-1]
	id, _ := last["site_request"].(string)
	if id == "" || last["_topic"] != commonkafka.TopicTgNotifications {
		s.t.Fatalf("the last message is not a code request: %v", last)
	}
	to, err := s.app.auth.FindRecipients(ctx, id)
	if err != nil {
		s.t.Fatal(err)
	}
	for _, tg := range to.Telegram {
		if to.ByName && !accounts.SameUsername(names[tg], to.Challenge.UsernameHint) {
			continue
		}
		op, err := s.app.auth.IssueDirect(ctx, id, accounts.Profile{TelegramID: tg, Username: names[tg]})
		if err != nil {
			s.t.Fatal(err)
		}
		return op.Code
	}
	return ""
}

func (b *browser) loginTelegram(typed string, p accounts.Profile) reply {
	b.s.t.Helper()
	ch := b.must(b.post("/api/auth/telegram/start", map[string]any{"username": typed}), 200)
	code, err := b.s.bot(ch.str("bot_url"), p)
	if err != nil {
		b.s.t.Fatal(err)
	}
	return b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}), 200)
}

func (b *browser) access() map[string]any {
	b.s.t.Helper()
	a, _ := b.must(b.get("/api/me"), 200).body["access"].(map[string]any)
	return a
}

func (b *browser) accountID() int64 {
	b.s.t.Helper()
	var id int64
	if err := b.s.pool.QueryRow(context.Background(), `SELECT account_id FROM web_sessions WHERE token_hash=$1`,
		webauth.HashToken(b.cookie(cookieSession))).Scan(&id); err != nil {
		b.s.t.Fatal(err)
	}
	return id
}

// callback — уведомление Platega, как его получает billing.
func (s *stand) callback(txID, status, amount, payload, secret string) int {
	body := fmt.Sprintf(`{"id":%q,"amount":%s,"currency":"RUB","status":%q,"paymentMethod":2,"payload":%q}`, txID, amount, status, payload)
	r := httptest.NewRequest(http.MethodPost, "/webhooks/platega", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-MerchantId", merchantID)
	r.Header.Set("X-Secret", secret)
	w := httptest.NewRecorder()
	s.bill.ServeHTTP(w, r)
	return w.Code
}

// waitPaid ждёт, пока billing проверит оплату: уведомление обрабатывается в фоне.
func (s *stand) waitPaid(order string) {
	s.t.Helper()
	for range 100 {
		if s.count(`SELECT count(*) FROM payments WHERE order_id=$1 AND status='succeeded'`, order) == 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	s.t.Fatalf("order %s is not paid", order)
}

// ---------------------------------------------------------------------------
// Сценарии.
// ---------------------------------------------------------------------------

// Новый человек без Telegram: регистрация по почте, пробный период, ссылка,
// оплата, привязка Telegram — и те же данные видит бот.
func TestEmailUserFullPath(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	if r := b.get("/api/me"); r.body["signed_in"] != false {
		t.Fatalf("anonymous: %s", r.raw)
	}
	if r := b.loginEmail("New.User@example.com"); r.body["created"] != true || r.str("purpose") != "login" {
		t.Fatalf("login: %s", r.raw)
	}
	if a := b.access(); a["state"] != "none" || a["trial_available"] != true {
		t.Fatalf("access %v", a)
	}
	b.must(b.post("/api/access/link", map[string]any{"platform": "ios", "app": "v2rage"}), 409)

	cmd := b.must(b.post("/api/trial", map[string]any{}), 200)
	if r := b.must(b.get("/api/commands/"+cmd.str("id")), 200); r.body["done"] != true {
		t.Fatalf("command %s", r.raw)
	}
	if a := b.access(); a["state"] != "trial" || a["days_left"] != 7.0 || a["trial_available"] != false {
		t.Fatalf("trial access %v", a)
	}
	if r := b.post("/api/trial", map[string]any{}); r.code() != "access_active" {
		t.Fatalf("second trial: %s", r.raw)
	}

	link := b.must(b.post("/api/access/link", map[string]any{"platform": "ios", "app": "v2rage"}), 200)
	if !strings.HasPrefix(link.str("subscription_url"), "https://sub.example/sub/") || !strings.HasPrefix(link.str("import_url"), "v2rage://import?url=https%3A%2F%2Fsub.example") {
		t.Fatalf("link %s", link.raw)
	}
	if link.header.Get("Cache-Control") != "no-store" || link.header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("headers %v", link.header)
	}

	// Оплата: возврат со страницы Platega сам по себе ничего не меняет.
	order := b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	st := b.must(b.get("/api/checkout/"+order), 200)
	if st.str("state") != "awaiting" || !strings.HasPrefix(st.str("pay_url"), "https://pay.platega.test/") || st.str("amount_rub") != "89" {
		t.Fatalf("order %s", st.raw)
	}
	if s.pg.last["return"] != siteURL+"/app/pay/"+order {
		t.Fatalf("return url %v", s.pg.last["return"])
	}
	b.must(b.get("/app/pay/"+order+"?status=success"), 200)
	if a := b.access(); a["state"] != "trial" {
		t.Fatalf("access changed by a browser return: %v", a)
	}
	tx := strings.TrimPrefix(st.str("pay_url"), "https://pay.platega.test/")
	if code := s.callback(tx, "CONFIRMED", "89", order, "wrong-secret-wrong-secret-0000"); code == 200 {
		t.Fatal("forged notification accepted")
	}
	s.pg.txs[tx]["status"] = "CONFIRMED"
	for range 3 {
		if code := s.callback(tx, "CONFIRMED", "89", order, "platega-secret-value-0123456789"); code != 200 {
			t.Fatalf("callback %d", code)
		}
	}
	s.waitPaid(order)
	if r := b.must(b.get("/api/checkout/"+order), 200); r.str("state") != "paid" || r.body["applied"] != false || r.str("pay_url") != "" {
		t.Fatalf("paid order %s", r.raw)
	}
	s.deliverPayments()
	if r := b.must(b.get("/api/checkout/"+order), 200); r.body["applied"] != true {
		t.Fatalf("applied order %s", r.raw)
	}
	if a := b.access(); a["state"] != "active" || a["days_left"] != 37.0 {
		t.Fatalf("paid access %v", a)
	}

	// Привязка Telegram.
	me := b.must(b.get("/api/me"), 200)
	if acc := me.body["account"].(map[string]any); acc["telegram"] != nil || acc["email"] != "New.User@example.com" {
		t.Fatalf("account %v", acc)
	}
	ch := b.must(b.post("/api/link/telegram/start", map[string]any{}), 200)
	oldToken := b.cookie(cookieSession)
	code, err := s.bot(ch.str("bot_url"), accounts.Profile{TelegramID: 7001, Username: "newbie"})
	if err != nil {
		t.Fatal(err)
	}
	if r := b.must(b.get("/api/auth/challenge/"+ch.str("id")), 200); r.body["code_sent"] != true || strings.Contains(r.raw, "newbie") || strings.Contains(r.raw, code) {
		t.Fatalf("challenge %s", r.raw)
	}
	if r := b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}), 200); r.str("link") != "linked" {
		t.Fatalf("link %s", r.raw)
	}
	if b.cookie(cookieSession) == oldToken {
		t.Fatal("session token is not rotated after linking")
	}
	id := b.accountID()
	if got, err := s.app.accounts.ResolveTelegram(context.Background(), 7001); err != nil || got != id {
		t.Fatalf("the bot sees account %d, the site %d (%v)", got, id, err)
	}
	// История: пробный период и одна оплата.
	h := b.must(b.get("/api/history"), 200).body["items"].([]any)
	if len(h) != 2 {
		t.Fatalf("history %v", h)
	}
	if first := h[0].(map[string]any); first["kind"] != "payment" || first["state"] != "paid" || first["channel"] != "web" {
		t.Fatalf("history %v", h)
	}
}

// Действующий клиент бота входит через Telegram, привязывает почту, выходит и
// возвращается по почте с тем же доступом.
func TestBotUserLinksEmailAndReturns(t *testing.T) {
	s := newStand(t)
	ctx := context.Background()
	if err := s.bus.subs.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: 5005}); err != nil {
		t.Fatal(err)
	}
	b := s.browser()
	if r := b.loginTelegram("@Client", accounts.Profile{TelegramID: 5005, Username: "client", FirstName: "Анна"}); r.body["created"] != nil {
		t.Fatalf("existing user is reported as new: %s", r.raw)
	}
	if b.accountID() != 5005 || b.access()["state"] != "trial" {
		t.Fatalf("account %d access %v", b.accountID(), b.access())
	}
	// Подтверждение устарело: сначала повторный код в бот.
	s.exec(`UPDATE web_sessions SET confirmed_at = now() - interval '16 minutes'`)
	if r := b.post("/api/link/email/start", map[string]any{"email": "client@example.com"}); r.code() != "confirm_required" {
		t.Fatalf("stale session: %s", r.raw)
	}
	re := b.must(b.post("/api/reauth/start", map[string]any{"kind": "telegram"}), 200)
	if _, err := s.bot(re.str("bot_url"), accounts.Profile{TelegramID: 6006}); err == nil {
		t.Fatal("someone else's telegram confirmed the account")
	}
	code, err := s.bot(re.str("bot_url"), accounts.Profile{TelegramID: 5005, Username: "client"})
	if err != nil {
		t.Fatal(err)
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": re.str("id"), "code": code}), 200)

	ch := b.must(b.post("/api/link/email/start", map[string]any{"email": "client@example.com"}), 200)
	if l := s.mail.letters[len(s.mail.letters)-1]; !strings.Contains(l.Subject, "привязки") || strings.ContainsAny(l.Subject, "0123456789") {
		t.Fatalf("subject %q", l.Subject)
	}
	if r := b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": s.mail.code(t)}), 200); r.str("link") != "linked" {
		t.Fatalf("link %s", r.raw)
	}
	b.must(b.post("/api/auth/logout", map[string]any{}), 200)
	if r := b.post("/api/trial", map[string]any{}); r.status != 401 {
		t.Fatalf("after logout: %d", r.status)
	}
	other := s.browser()
	other.loginEmail("CLIENT@example.com")
	if other.accountID() != 5005 || other.access()["state"] != "trial" {
		t.Fatalf("email login opened account %d", other.accountID())
	}
	if n := s.count(`SELECT count(*) FROM accounts`); n != 1 {
		t.Fatalf("accounts %d", n)
	}
}

// Старое имя A занял B: введённое имя ни в каком порядке не открывает чужой
// аккаунт.
func TestTelegramLoginIgnoresTypedName(t *testing.T) {
	a := accounts.Profile{TelegramID: 1111, Username: "new_a"}
	c := accounts.Profile{TelegramID: 2222, Username: "old_a"}
	for _, first := range []string{"A", "B"} {
		s := newStand(t)
		s.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (1111, 'old_a')`)
		s.exec(`INSERT INTO user_subscriptions (telegram_id, status, started_at, expires_at) VALUES (1111, 'active', now(), now() + interval '20 days')`)
		ba, bb := s.browser(), s.browser()
		if first == "A" {
			ba.loginTelegram("new_a", a)
			bb.loginTelegram("old_a", c)
		} else {
			bb.loginTelegram("old_a", c)
			ba.loginTelegram("@NEW_A", a)
		}
		if ba.accountID() != 1111 || ba.access()["state"] != "active" {
			t.Fatalf("%s first: A opened %d", first, ba.accountID())
		}
		if bb.accountID() != 2222 || bb.access()["state"] != "none" {
			t.Fatalf("%s first: B opened %d with %v", first, bb.accountID(), bb.access())
		}
	}
	s := newStand(t)
	b := s.browser()
	b.loginTelegram("", accounts.Profile{TelegramID: 3333}) // без имени
	if b.accountID() != 3333 {
		t.Fatal("login without a username")
	}
	if r := s.browser().post("/api/auth/telegram/start", map[string]any{"username": "имя"}); r.code() != "invalid_username" {
		t.Fatalf("bad username: %s", r.raw)
	}
}

// Код приходит сразу после ввода имени — для входа, привязки и подтверждения.
// Ссылку на бота никто не открывает.
func TestTelegramCodeWithoutOpeningTheBot(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (5005, 'Client'), (7001, 'newbie')`)
	names := map[int64]string{5005: "Client", 7001: "newbie"}

	// Вход.
	b := s.browser()
	ch := b.must(b.post("/api/auth/telegram/start", map[string]any{"username": "@client"}), 200)
	if ch.body["direct"] != true || ch.body["code_sent"] != true || ch.body["resend_in"].(float64) < 55 || ch.str("bot_url") == "" {
		t.Fatalf("challenge %s", ch.raw)
	}
	sent := s.bus.sent[len(s.bus.sent)-1]
	if len(s.bus.sent) != 1 || sent["site_request"] != ch.str("id") {
		t.Fatalf("messages %v", s.bus.sent)
	}
	// В очереди только номер запроса: ни имени, ни кода, ни адресата.
	if raw := fmt.Sprint(sent); strings.Contains(raw, "client") || sent["telegram_id"] != 0.0 || sent["message"] != "" {
		t.Fatalf("message %v", sent)
	}
	if r := b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}); r.code() != "too_soon" {
		t.Fatalf("resend at once: %s", r.raw)
	}
	first := s.answer(names)
	s.exec(`UPDATE web_auth_challenges SET asked_at = now() - interval '61 seconds'`)
	again := b.must(b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}), 200)
	if again.str("id") != ch.str("id") || again.body["direct"] != true || again.body["resend_in"].(float64) < 55 {
		t.Fatalf("resend %s", again.raw)
	}
	code := s.answer(names)
	if first != code {
		if r := b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": first}); r.code() != "wrong_code" {
			t.Fatalf("previous code: %s", r.raw)
		}
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}), 200)
	if b.accountID() != 5005 {
		t.Fatalf("account %d", b.accountID())
	}

	// Подтверждение: в Telegram аккаунта, имя не нужно.
	re := b.must(b.post("/api/reauth/start", map[string]any{"kind": "telegram"}), 200)
	if re.body["direct"] != true {
		t.Fatalf("reauth %s", re.raw)
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": re.str("id"), "code": s.answer(nil)}), 200)

	// Привязка к аккаунту с почтой. Пустой аккаунт, который бот завёл этому
	// Telegram раньше, присоединяется к нему.
	m := s.browser()
	m.loginEmail("mail@example.com")
	link := m.must(m.post("/api/link/telegram/start", map[string]any{"username": "t.me/Newbie"}), 200)
	if r := m.must(m.post("/api/auth/verify", map[string]any{"challenge": link.str("id"), "code": s.answer(names)}), 200); r.str("link") != "merged" {
		t.Fatalf("link %s", r.raw)
	}
	if got, err := s.app.accounts.ResolveTelegram(context.Background(), 7001); err != nil || got != m.accountID() {
		t.Fatalf("the bot sees account %d (%v)", got, err)
	}

	// Kafka недоступна: вход не прерывается, остаётся ссылка.
	s.bus.err = errors.New("kafka down")
	v := s.browser()
	down := v.must(v.post("/api/auth/telegram/start", map[string]any{"username": "client"}), 200)
	if _, err := s.bot(down.str("bot_url"), accounts.Profile{TelegramID: 5005, Username: "Client"}); err != nil {
		t.Fatalf("the link: %v", err)
	}
}

// Ответы сайта для знакомого и незнакомого имени одинаковы, а число сообщений
// одному человеку ограничено.
func TestTelegramNamesCannotBeProbedOrSpammed(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (5005, 'known_user')`)
	names := map[int64]string{5005: "known_user"}
	// Номер запроса и ссылка случайны, а имя — то, что ввели.
	hide := regexp.MustCompile(`"(id|bot_url|username)":"[^"]+"|"bot_qr":\[[^\]]+\]`)

	run := func(name string) []string {
		var log []string
		b := s.browser()
		note := func(r reply) {
			log = append(log, fmt.Sprintf("%d %s", r.status, hide.ReplaceAllString(r.raw, "-")))
		}
		ch := b.post("/api/auth/telegram/start", map[string]any{"username": name})
		note(ch)
		bad := "000000"
		if code := s.answer(names); code == bad {
			bad = "000001"
		}
		note(b.get("/api/auth/challenge/" + ch.str("id")))
		for range 6 {
			note(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": bad}))
		}
		note(b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}))
		// Ещё четыре запроса с этим именем проходят, дальше — только ссылка.
		for range 6 {
			next := b.post("/api/auth/telegram/start", map[string]any{"username": name})
			log = append(log, fmt.Sprintf("%d direct=%v code_sent=%v link=%t", next.status, next.body["direct"], next.body["code_sent"], next.str("bot_url") != ""))
		}
		return log
	}
	known, unknown := run("known_user"), run("nobody_here")
	for i := range known {
		// Секунды в ответах могут разойтись из-за скорости машины.
		if secondsRe.ReplaceAllString(known[i], "$1:N") != secondsRe.ReplaceAllString(unknown[i], "$1:N") {
			t.Errorf("step %d differs:\nknown   %s\nunknown %s", i, known[i], unknown[i])
		}
	}
	tail := known[len(known)-6:]
	for i, want := range []string{"direct=true", "direct=true", "direct=true", "direct=true", "direct=<nil>", "direct=<nil>"} {
		if !strings.Contains(tail[i], want) || !strings.Contains(tail[i], "link=true") {
			t.Fatalf("request %d: %s, want %s", i+2, tail[i], want)
		}
	}
	asked := 0
	for _, m := range s.bus.sent {
		if m["site_request"] != nil {
			asked++
		}
	}
	if asked != 10 {
		t.Fatalf("requests to the bot: %d, want 5 per name", asked)
	}

	// Повтор сверх порога: понятный ответ, вход по ссылке остаётся.
	b := s.browser()
	ch := b.must(b.post("/api/auth/telegram/start", map[string]any{"username": "third_user"}), 200)
	s.exec(`UPDATE web_rate_limits SET hits = 1000 WHERE bucket = $1`, s.app.limits.bucket(limitCodesPerName, "@third_user"))
	s.exec(`UPDATE web_auth_challenges SET asked_at = now() - interval '61 seconds'`)
	if r := b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}); r.code() != "telegram_limit" {
		t.Fatalf("over the limit: %s", r.raw)
	}
	if _, err := s.bot(ch.str("bot_url"), accounts.Profile{TelegramID: 9999}); err != nil {
		t.Fatalf("the link: %v", err)
	}
}

// Подбор кода через множество входов останавливает общий порог, но человека,
// открывшего ссылку, он не касается.
func TestWrongCodesByNameAreLimited(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	ch := b.must(b.post("/api/auth/telegram/start", map[string]any{"username": "victim"}), 200)
	s.exec(`INSERT INTO web_rate_limits (bucket, window_start, hits) VALUES ($1, date_trunc('day', now() AT TIME ZONE 'utc') AT TIME ZONE 'utc', $2)`,
		s.app.limits.bucket(limitWrongCodes, "@victim"), limitWrongCodes.max)
	if r := b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": "000000"}); r.status != 429 {
		t.Fatalf("over the limit: %s", r.raw)
	}
	next := b.must(b.post("/api/auth/telegram/start", map[string]any{"username": "Victim"}), 200)
	if next.body["direct"] != nil || next.body["code_sent"] != false {
		t.Fatalf("a code is still sent by name: %s", next.raw)
	}
	code, err := s.bot(ch.str("bot_url"), accounts.Profile{TelegramID: 8080, Username: "victim"})
	if err == nil {
		t.Fatal("a replaced request accepts the link")
	}
	if code, err = s.bot(next.str("bot_url"), accounts.Profile{TelegramID: 8080, Username: "victim"}); err != nil {
		t.Fatal(err)
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": next.str("id"), "code": code}), 200)
	if b.accountID() != 8080 {
		t.Fatalf("account %d", b.accountID())
	}
}

var secondsRe = regexp.MustCompile(`("resend_in"|"expires_in")(:\d+)`)

func TestCodeProtection(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	ch := b.must(b.post("/api/auth/email/start", map[string]any{"email": "victim@example.com"}), 200)
	code := s.mail.code(t)
	if strings.Contains(ch.raw, code) {
		t.Fatal("the code is in the API answer")
	}
	stranger := s.browser()
	stranger.must(stranger.post("/api/auth/email/start", map[string]any{"email": "stranger@example.com"}), 200)
	if r := stranger.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}); r.code() != "challenge_gone" {
		t.Fatalf("another browser: %s", r.raw)
	}
	if r := stranger.get("/api/auth/challenge/" + ch.str("id")); r.code() != "challenge_gone" {
		t.Fatalf("another browser reads the challenge: %s", r.raw)
	}
	bad := "000000"
	if code == bad {
		bad = "000001"
	}
	for i := 4; i >= 0; i-- {
		r := b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": bad})
		if i > 0 && (r.code() != "wrong_code" || r.body["error"].(map[string]any)["details"].(map[string]any)["attempts_left"] != float64(i)) {
			t.Fatalf("attempt with %d left: %s", i, r.raw)
		}
		if i == 0 && r.code() != "no_attempts" {
			t.Fatalf("last attempt: %s", r.raw)
		}
	}
	if r := b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}); r.status == 200 {
		t.Fatal("the code works after the attempts are over")
	}
	if n := s.count(`SELECT count(*) FROM accounts`); n != 0 {
		t.Fatalf("accounts %d", n)
	}
	// Ответ одинаков для существующего и нового адреса.
	s.exec(`INSERT INTO accounts (account_id, email, email_key) VALUES (nextval('account_id_seq'), 'known@example.com', 'known@example.com')`)
	known := s.browser().post("/api/auth/email/start", map[string]any{"email": "known@example.com"})
	fresh := s.browser().post("/api/auth/email/start", map[string]any{"email": "fresh@example.com"})
	for _, k := range []string{"kind", "purpose", "code_sent", "expires_in", "resend_in"} {
		if fmt.Sprint(known.body[k]) != fmt.Sprint(fresh.body[k]) && k != "expires_in" && k != "resend_in" {
			t.Fatalf("answers differ in %s: %s %s", k, known.raw, fresh.raw)
		}
	}
}

func TestResendAndMailFailures(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	ch := b.must(b.post("/api/auth/email/start", map[string]any{"email": "a@example.com"}), 200)
	first := s.mail.code(t)
	if r := b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}); r.code() != "too_soon" {
		t.Fatalf("early resend: %s", r.raw)
	}
	s.exec(`UPDATE web_auth_challenges SET last_sent_at = now() - interval '61 seconds'`)
	b.must(b.post("/api/auth/resend", map[string]any{"challenge": ch.str("id")}), 200)
	second := s.mail.code(t)
	if first != second {
		if r := b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": first}); r.code() != "wrong_code" {
			t.Fatalf("previous code: %s", r.raw)
		}
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": second[:3] + " " + second[3:]}), 200)

	// Почтовая служба недоступна: ошибка понятна, повтор возможен сразу.
	s.mail.err = fmt.Errorf("mail api: http 401")
	b2 := s.browser()
	r := b2.post("/api/auth/email/start", map[string]any{"email": "b@example.com"})
	if r.code() != "mail_failed" {
		t.Fatalf("mail failure: %s", r.raw)
	}
	s.mail.err = nil
	id := r.body["error"].(map[string]any)["details"].(map[string]any)["challenge"].(map[string]any)["id"].(string)
	b2.must(b2.post("/api/auth/resend", map[string]any{"challenge": id}), 200)
	b2.must(b2.post("/api/auth/verify", map[string]any{"challenge": id, "code": s.mail.code(t)}), 200)

	for _, bad := range []string{"", "no-at", "a@b", "a@ example.com", "<a@example.com>", "a@example.com\r\nBcc: x@example.com"} {
		if r := s.browser().post("/api/auth/email/start", map[string]any{"email": bad}); r.code() != "invalid_email" {
			t.Errorf("%q: %s", bad, r.raw)
		}
	}
	// Ограничение писем на адрес.
	var last reply
	for range limitMailPerAddress.max + 1 {
		last = s.browser().post("/api/auth/email/start", map[string]any{"email": "flood@example.com"})
	}
	if last.code() != "mail_limit" {
		t.Fatalf("flood: %s", last.raw)
	}
}

func TestCrossSiteRequestsAreRejected(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	for name, h := range map[string]map[string]string{
		"foreign origin":  {"Origin": "https://evil.example"},
		"no origin":       {"Origin": ""},
		"null origin":     {"Origin": "null"},
		"no header":       {"X-House-Request": ""},
		"form encoding":   {"Content-Type": "application/x-www-form-urlencoded"},
		"cross-site hint": {"Origin": "", "Sec-Fetch-Site": "cross-site"},
	} {
		if r := b.do(http.MethodPost, "/api/trial", map[string]any{}, h); r.status != 403 {
			t.Errorf("%s: http %d", name, r.status)
		}
	}
	if len(s.bus.sent) != 0 {
		t.Fatalf("commands %v", s.bus.sent)
	}
	if r := b.do(http.MethodPost, "/api/trial", map[string]any{}, map[string]string{"Origin": "", "Sec-Fetch-Site": "same-origin"}); r.status != 200 {
		t.Errorf("same-origin request without Origin: %s", r.raw)
	}
	for _, path := range []string{"/api/trial", "/api/checkout", "/api/auth/logout"} {
		if r := b.get(path); r.status == 200 {
			t.Errorf("GET %s has an effect", path)
		}
	}
}

// Сайт платит только через Platega — что бы ни прислал браузер.
func TestWebPaymentsArePlategaOnly(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	for _, body := range []map[string]any{
		{"plan_code": "monthly_30d", "provider": "yookassa"},
		{"plan_code": "monthly_30d", "payment_provider": "yookassa"},
		{"plan_code": "monthly_30d", "channel": "bot"},
		{"plan_code": "monthly_30d", "telegram_id": 1},
		{"plan_code": "monthly_30d", "amount": "1"},
		{"plan_code": "free"},
	} {
		if r := b.post("/api/checkout", body); r.status != 400 {
			t.Errorf("%v: http %d %s", body, r.status, r.raw)
		}
	}
	if len(s.bus.sent) != 0 {
		t.Fatalf("commands %v", s.bus.sent)
	}
	id := b.must(b.post("/api/checkout", map[string]any{"plan_code": "annual_360d"}), 200).str("id")
	cmd := s.bus.sent[0]
	if cmd["payment_provider"] != "platega" || cmd["channel"] != "web" || cmd["telegram_id"] != float64(b.accountID()) || cmd["_key"] != strconv.FormatInt(b.accountID(), 10) {
		t.Fatalf("command %v", cmd)
	}

	// Чужой и ботовский заказы через сайт не открыть и не оплатить.
	other := s.browser()
	other.loginEmail("other@example.com")
	if r := other.get("/api/checkout/" + id); r.status != 404 || strings.Contains(r.raw, "platega") {
		t.Fatalf("someone else's order: %s", r.raw)
	}
	s.exec(`INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key, provider, channel, plan_code, duration_days, confirmation_url, payment_id)
		VALUES ('bot-order', $1, 'subscription_purchase', 'pending', 89, 'RUB', 'k1', 'yookassa', 'bot', 'monthly_30d', 30, 'https://yoomoney.test/pay', 'yk1')`, b.accountID())
	if r := b.get("/api/checkout/bot-order"); r.status != 404 {
		t.Fatalf("bot order on the site: %s", r.raw)
	}
	h := b.must(b.get("/api/history"), 200)
	if strings.Contains(h.raw, "yoomoney.test") || strings.Contains(h.raw, "pay.platega.test") || strings.Contains(h.raw, "bot-order") {
		t.Fatalf("history reveals a payment link: %s", h.raw)
	}
	if !strings.Contains(h.raw, id) || !strings.Contains(h.raw, `"yookassa"`) {
		t.Fatalf("history is incomplete: %s", h.raw)
	}
}

func TestCheckoutStates(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	state := func(id string) string { return b.must(b.get("/api/checkout/"+id), 200).str("state") }

	s.pg.fail = true
	id := b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if st := state(id); st != "failed" {
		t.Fatalf("provider refused: %s", st)
	}
	s.pg.fail = false
	id = b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if st := state(id); st != "awaiting" {
		t.Fatalf("retry: %s", st)
	}
	// Двойное нажатие: второй заказ ведёт на тот же счёт.
	again := b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if a, c := b.get("/api/checkout/"+id).str("pay_url"), b.get("/api/checkout/"+again).str("pay_url"); a != c || a == "" {
		t.Fatalf("different invoices: %s %s", a, c)
	}
	for status, want := range map[string]string{"canceled": "canceled", "review_required": "review", "chargebacked": "refunded"} {
		s.exec(`UPDATE payments SET status=$2, review_reason='x', paid_at=now() WHERE order_id=$1`, id, status)
		if st := state(id); st != want {
			t.Errorf("%s: %s, want %s", status, st, want)
		}
	}
	s.exec(`UPDATE payments SET status='pending', expires_at=now() - interval '1 minute' WHERE order_id=$1`, id)
	if r := b.get("/api/checkout/" + id); r.str("state") != "expired" || r.str("pay_url") != "" {
		t.Fatalf("expired: %s", r.raw)
	}
	// Billing ещё не ответил; команда не отправлена.
	s.bus.hold = true
	id = b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	if r := b.get("/api/checkout/" + id); r.str("state") != "preparing" || r.body["slow"] != false {
		t.Fatalf("preparing: %s", r.raw)
	}
	s.exec(`UPDATE web_commands SET created_at = now() - interval '1 minute'`)
	if r := b.get("/api/checkout/" + id); r.body["slow"] != true {
		t.Fatalf("slow: %s", r.raw)
	}
	s.bus.err = fmt.Errorf("kafka down")
	if r := b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}); r.code() != "unavailable" || strings.Contains(r.raw, "kafka") {
		t.Fatalf("kafka down: %s", r.raw)
	}
}

func TestTrialAbuseRules(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("first@example.com")
	b.must(b.post("/api/trial", map[string]any{}), 200)
	b.post("/api/auth/logout", map[string]any{})

	// Новая почта в том же браузере: пробный период — после привязки Telegram.
	b.loginEmail("second@example.com")
	if r := b.post("/api/trial", map[string]any{}); r.code() != "trial_needs_telegram" {
		t.Fatalf("same device: %s", r.raw)
	}
	ch := b.must(b.post("/api/link/telegram/start", map[string]any{}), 200)
	code, err := s.bot(ch.str("bot_url"), accounts.Profile{TelegramID: 8001})
	if err != nil {
		t.Fatal(err)
	}
	b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}), 200)
	b.must(b.post("/api/trial", map[string]any{}), 200)
	if b.access()["state"] != "trial" {
		t.Fatal("no trial after linking telegram")
	}

	// Псевдоним почты, с которой пробный период уже был, — в чистом браузере.
	alias := s.browser()
	alias.loginEmail("first+again@example.com")
	if r := alias.post("/api/trial", map[string]any{}); r.code() != "trial_used" {
		t.Fatalf("alias: %s", r.raw)
	}
	for _, m := range []string{"x@mailinator.com", "x@sub.yopmail.com"} {
		d := s.browser()
		d.loginEmail(m)
		if r := d.post("/api/trial", map[string]any{}); r.code() != "trial_needs_telegram" {
			t.Fatalf("%s: %s", m, r.raw)
		}
	}
	// Много пробных периодов с одного адреса.
	last := ""
	for i := range limitTrialAddress.max + 1 {
		n := s.browser()
		n.ip = "198.51.100.9"
		n.loginEmail(fmt.Sprintf("many%d@example.com", i))
		last = n.post("/api/trial", map[string]any{}).code()
	}
	if last != "trial_needs_telegram" {
		t.Fatalf("address limit: %q", last)
	}
	// Telegram, у которого пробный период уже был, второго не даёт.
	if err := s.bus.subs.HandleStartTrial(context.Background(), &kafkacontracts.StartTrialCommand{TelegramID: 8002}); err != nil {
		t.Fatal(err)
	}
	s.exec(`UPDATE user_subscriptions SET status='expired', expires_at=now() - interval '1 day' WHERE telegram_id=8002`)
	u := s.browser()
	u.loginTelegram("", accounts.Profile{TelegramID: 8002})
	if r := u.post("/api/trial", map[string]any{}); r.code() != "trial_used" {
		t.Fatalf("used telegram: %s", r.raw)
	}
}

// paidByCard — оплата в боте, уже применённая к подписке.
func (s *stand) paidByCard(accountID int64, payment string, days int) {
	s.t.Helper()
	s.exec(`INSERT INTO payments (idempotence_key, order_id, payment_id, telegram_id, checkout_type, plan_code, duration_days, amount_value, currency, status, provider, channel, paid_at)
		VALUES ($1, $1, $1, $2, 'subscription_purchase', 'monthly_30d', $3, 89, 'RUB', 'succeeded', 'yookassa', 'bot', now())`, payment, accountID, days)
	if err := s.bus.subs.HandleBillingPaymentSucceeded(context.Background(), &kafkacontracts.BillingPaymentSucceededEvent{
		CheckoutType: kafkacontracts.BillingCheckoutTypeSubscription, TelegramID: accountID, OrderID: payment, PaymentID: payment,
		PlanCode: kafkacontracts.PlanCodeMonthly, DurationDays: days, PaidAt: time.Now(),
	}); err != nil {
		s.t.Fatal(err)
	}
}

// link привязывает Telegram к аккаунту браузера и возвращает итог.
func (b *browser) link(p accounts.Profile) reply {
	b.s.t.Helper()
	ch := b.must(b.post("/api/link/telegram/start", map[string]any{}), 200)
	code, err := b.s.bot(ch.str("bot_url"), p)
	if err != nil {
		b.s.t.Fatal(err)
	}
	return b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": code}), 200)
}

// Платная подписка у обоих: объединить нельзя, оба остаются как были.
func TestTwoPaidAccountsAreNotMerged(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (4004, 'bot_user')`)
	s.paidByCard(4004, "p-bot", 30)
	b := s.browser()
	b.loginEmail("a@example.com")
	id := b.accountID()
	s.paidByCard(id, "p-site", 90)
	r := b.link(accounts.Profile{TelegramID: 4004})
	if r.str("link") != "conflict" || r.str("reason") != "both_paid" || r.body["conflict_id"] == nil || r.body["merge"] != nil {
		t.Fatalf("conflict %s", r.raw)
	}
	if b.accountID() != id || b.access()["days_left"] != 90.0 {
		t.Fatal("the site account changed")
	}
	if n := s.count(`SELECT count(*) FROM user_subscriptions WHERE status='active'`); n != 2 {
		t.Fatalf("subscriptions %d", n)
	}
	// Вторую почту или второй Telegram к аккаунту не привязать.
	if r := b.post("/api/link/email/start", map[string]any{"email": "b@example.com"}); r.code() != "email_exists" {
		t.Fatalf("second email: %s", r.raw)
	}
	// Подписка в боте закончилась — та же привязка теперь проходит.
	s.exec(`UPDATE user_subscriptions SET expires_at = now() - interval '1 hour', status='expired' WHERE telegram_id=4004`)
	r = b.link(accounts.Profile{TelegramID: 4004})
	if r.str("link") != "merged" || b.accountID() != id || b.access()["days_left"] != 90.0 {
		t.Fatalf("after one of them ended: %s", r.raw)
	}
}

// Платная подписка только в боте, на сайте — пробный период: остаётся аккаунт
// бота, сессия переходит к нему, дни складываются.
func TestTrialOnTheSiteJoinsThePaidBotAccount(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO telegram_users (telegram_id, username) VALUES (4004, 'bot_user')`)
	s.paidByCard(4004, "p-bot", 30)
	b := s.browser()
	b.loginEmail("a@example.com")
	b.must(b.post("/api/trial", map[string]any{}), 200)
	site := b.accountID()
	order := b.must(b.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")

	r := b.link(accounts.Profile{TelegramID: 4004})
	m, _ := r.body["merge"].(map[string]any)
	if r.str("link") != "merged" || m == nil || m["added_days"] != 7.0 || m["trial_dropped"] != false {
		t.Fatalf("merge %s", r.raw)
	}
	if id := b.accountID(); id != 4004 {
		t.Fatalf("the session belongs to %d", id)
	}
	if a := b.access(); a["state"] != "active" || a["days_left"] != 37.0 {
		t.Fatalf("access %v", a)
	}
	// Заказ, начатый до объединения, остался своим, и оплатить его можно.
	if r := b.must(b.get("/api/checkout/"+order), 200); r.str("state") != "awaiting" {
		t.Fatalf("order of the merged account: %s", r.raw)
	}
	if n := s.count(`SELECT count(*) FROM account_merges WHERE from_account_id=$1 AND to_account_id=4004`, site); n != 1 {
		t.Fatalf("ledger %d", n)
	}
	// Повтор кода ничего не меняет, и входят теперь обоими способами в один аккаунт.
	for _, login := range []func(*browser){
		func(x *browser) { x.loginEmail("a@example.com") },
		func(x *browser) { x.loginTelegram("", accounts.Profile{TelegramID: 4004}) },
	} {
		x := s.browser()
		login(x)
		if x.accountID() != 4004 || x.access()["days_left"] != 37.0 {
			t.Fatal("the two logins open different accounts")
		}
	}
}

func TestSessions(t *testing.T) {
	s := newStand(t)
	a, b := s.browser(), s.browser()
	a.loginEmail("a@example.com")
	b.loginEmail("a@example.com")
	stolen := a.cookie(cookieSession)
	list := a.must(a.get("/api/sessions"), 200).body["sessions"].([]any)
	if len(list) != 2 || list[0].(map[string]any)["current"] != true || list[0].(map[string]any)["label"] != "Chrome, Windows" {
		t.Fatalf("sessions %v", list)
	}
	a.must(a.post("/api/sessions/revoke", map[string]any{}), 200) // все, кроме текущего
	if r := b.get("/api/history"); r.status != 401 {
		t.Fatalf("revoked session: %d", r.status)
	}
	a.must(a.get("/api/history"), 200)

	// Чужой сеанс не завершить.
	other := s.browser()
	other.loginEmail("b@example.com")
	other.must(other.post("/api/sessions/revoke", map[string]any{"id": s.count(`SELECT id FROM web_sessions WHERE token_hash=$1`, webauth.HashToken(stolen))}), 200)
	a.must(a.get("/api/history"), 200)

	// Новый вход закрывает прежнюю сессию этого браузера.
	a.loginEmail("a@example.com")
	thief := s.browser()
	thief.header = nil
	if r := thief.do(http.MethodGet, "/api/history", nil, map[string]string{"Cookie": cookieSession + "=" + stolen}); r.status != 401 {
		t.Fatalf("old token still works: %d", r.status)
	}
	s.exec(`UPDATE web_sessions SET last_seen_at = now() - interval '31 days'`)
	if r := a.get("/api/history"); r.status != 401 {
		t.Fatalf("idle session: %d", r.status)
	}
	// Токены в базе не хранятся.
	if n := s.count(`SELECT count(*) FROM web_sessions s WHERE row_to_json(s)::text LIKE '%' || $1 || '%'`, stolen); n != 0 {
		t.Fatal("plain token in the database")
	}
}

// Кнопка «Подключить» из бота: билет меняется на ссылку и перестаёт
// действовать после перевыпуска.
func TestConnectTicket(t *testing.T) {
	s := newStand(t)
	ctx := context.Background()
	if err := s.bus.subs.HandleStartTrial(ctx, &kafkacontracts.StartTrialCommand{TelegramID: 9009}); err != nil {
		t.Fatal(err)
	}
	seal := func(id int64) string {
		u, err := s.app.cfg.Keys.ConnectURL(siteURL, webauth.Ticket{AccountID: id, Platform: "android", Client: "incy", IssuedAt: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		return strings.SplitN(u, "#t=", 2)[1]
	}
	ticket := seal(9009)
	b := s.browser()
	r := b.must(b.post("/api/connect/open", map[string]any{"ticket": ticket}), 200)
	if r.str("platform") != "android" || r.str("app") != "incy" || !strings.HasPrefix(r.str("import_url"), "incy://add/https://sub.example/sub/") {
		t.Fatalf("link %s", r.raw)
	}
	// Рядом — ссылки на остальные приложения этого устройства, а адрес для другого
	// устройства помечен: страница там ничего не запускает сама.
	if others := fmt.Sprint(r.body["others"]); !strings.Contains(others, "v2raytun://import/https://sub.example/sub/") ||
		!strings.Contains(others, "happ://add/") || strings.Contains(others, "incy://") || !strings.HasSuffix(r.str("handoff_url"), "&other") {
		t.Fatalf("other ways %s", r.raw)
	}
	if r := b.must(b.post("/api/connect/open", map[string]any{"ticket": ticket, "platform": "ios", "app": "streisand"}), 200); !strings.HasPrefix(r.str("import_url"), "streisand://import/https://sub.example/sub/") || !strings.HasSuffix(r.str("subscription_url"), "?c=streisand") {
		t.Fatalf("other app %s", r.raw)
	}
	// Happ на Linux ссылка не открывает: только вручную.
	if r := b.must(b.post("/api/connect/open", map[string]any{"ticket": ticket, "platform": "linux", "app": "happ"}), 200); r.str("import_url") != "" || !strings.HasSuffix(r.str("subscription_url"), "?c=happ") {
		t.Fatalf("manual import only %s", r.raw)
	}
	// Подключение видно только по данным узла.
	if r := b.must(b.post("/api/connect/status", map[string]any{"ticket": ticket}), 200); r.body["seen"] != nil {
		t.Fatalf("connection is reported without traffic: %s", r.raw)
	}
	s.exec(`INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink, last_traffic_at) VALUES (9009, 'n1', 10, 0, now())`)
	if r := b.must(b.post("/api/connect/status", map[string]any{"ticket": ticket}), 200); r.body["seen"] == nil {
		t.Fatalf("traffic is not visible: %s", r.raw)
	}
	if err := s.bus.subs.HandleRotateToken(ctx, &kafkacontracts.RotateTokenCommand{TelegramID: 9009}); err != nil {
		t.Fatal(err)
	}
	if r := b.post("/api/connect/open", map[string]any{"ticket": ticket}); r.code() != "ticket_expired" {
		t.Fatalf("ticket after rotation: %s", r.raw)
	}
	b.must(b.post("/api/connect/open", map[string]any{"ticket": seal(9009)}), 200)
	for _, bad := range []string{"", "abc", ticket[:len(ticket)-2] + "AA"} {
		if r := b.post("/api/connect/open", map[string]any{"ticket": bad}); r.code() != "ticket_expired" {
			t.Errorf("%q: %s", bad, r.raw)
		}
	}
	s.exec(`UPDATE user_subscriptions SET status='expired', expires_at=now()`)
	if r := b.post("/api/connect/open", map[string]any{"ticket": seal(9009)}); r.code() != "no_access" {
		t.Fatalf("without access: %s", r.raw)
	}
	if r := b.post("/api/connect/status", map[string]any{}); r.status != 401 {
		t.Fatalf("status without a ticket: %d", r.status)
	}
}

func TestReferrals(t *testing.T) {
	s := newStand(t)
	host := s.browser()
	host.loginEmail("host@example.com")
	f := host.must(host.get("/api/friends"), 200)
	u, _ := url.Parse(f.str("site_url"))
	ref := u.Query().Get("ref")
	if ref == "" || !strings.HasSuffix(f.str("bot_url"), "?start=ref_"+ref) {
		t.Fatalf("links %s", f.raw)
	}
	join := func(b *browser, email string) {
		ch := b.must(b.post("/api/auth/email/start", map[string]any{"email": email}), 200)
		b.must(b.post("/api/auth/verify", map[string]any{"challenge": ch.str("id"), "code": s.mail.code(t), "ref": ref}), 200)
	}
	guest := s.browser()
	join(guest, "guest@example.com")
	if n := s.count(`SELECT count(*) FROM referrals WHERE referrer_telegram_id=$1 AND referee_telegram_id=$2`, host.accountID(), guest.accountID()); n != 1 {
		t.Fatal("the invitation is not recorded")
	}
	// Второй аккаунт самого пригласившего на том же устройстве.
	host.post("/api/auth/logout", map[string]any{})
	join(host, "host2@example.com")
	if n := s.count(`SELECT count(*) FROM referrals`); n != 1 {
		t.Fatal("self-invitation from the same device is counted")
	}
	// Вход существующего пользователя приглашением не считается.
	again := s.browser()
	join(again, "guest@example.com")
	if n := s.count(`SELECT count(*) FROM referrals`); n != 1 {
		t.Fatal("an existing user is counted as invited")
	}

	// Друг оплатил — доступен месяц, начисляется один раз.
	order := guest.must(guest.post("/api/checkout", map[string]any{"plan_code": "monthly_30d"}), 200).str("id")
	tx := strings.TrimPrefix(guest.get("/api/checkout/"+order).str("pay_url"), "https://pay.platega.test/")
	s.pg.txs[tx]["status"] = "CONFIRMED"
	s.callback(tx, "CONFIRMED", "89", order, "platega-secret-value-0123456789")
	s.waitPaid(order)
	s.deliverPayments()
	h := s.browser()
	h.loginEmail("host@example.com")
	if f := h.must(h.get("/api/friends"), 200); f.body["available_months"] != 1.0 {
		t.Fatalf("friends %s", f.raw)
	}
	for range 2 {
		h.must(h.post("/api/friends/redeem", map[string]any{}), 200)
	}
	if a := h.access(); a["days_left"] != 30.0 {
		t.Fatalf("bonus access %v", a)
	}
}

func TestPagesAndHeaders(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	for path, status := range map[string]int{
		"/": 200, "/login": 200, "/help": 200, "/help/apple-region": 200, "/connect": 200, "/legal/offer": 200,
		"/app": 200, "/app/plans": 200, "/app/pay/123": 200, "/app/unknown": 404, "/app/pay/1/2": 404, "/nope": 404,
		"/legal/unknown": 404, "/robots.txt": 200, "/pages/home.html": 404, "/../config.go": 307, "/api/unknown": 404,
	} {
		r := b.get(path)
		if r.status != status {
			t.Errorf("%s: http %d, want %d", path, r.status, status)
		}
		if csp := r.header.Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'none'") || strings.Contains(csp, "unsafe") {
			t.Errorf("%s: CSP %q", path, csp)
		}
	}
	for path, want := range map[string]string{"/login/": "/login", "/legal/offer/": "/legal/offer", "/app/plans/": "/app/plans"} {
		if r := b.get(path); r.status != 308 || r.header.Get("Location") != want {
			t.Errorf("trailing slash %s: %d %s", path, r.status, r.header.Get("Location"))
		}
	}
	// Сайт не переадресует по чужому пути: браузер понял бы «/\» как «//».
	for _, path := range []string{"/%5Cevil.example/", "/%5C%5Cevil.example/", "/%2F%2Fevil.example/", "/%09/evil.example/", "/nope/"} {
		if r := b.get(path); strings.Contains(r.header.Get("Location"), "evil") && !strings.HasPrefix(r.header.Get("Location"), "/evil") || r.status == 308 {
			t.Errorf("%s: %d redirects to %q", path, r.status, r.header.Get("Location"))
		}
	}
	home := b.get("/")
	if !strings.Contains(home.raw, "<b>89</b>") || strings.Contains(home.raw, "{{") {
		t.Fatalf("home page %s", home.raw)
	}
	// В страницу не попадает ничего секретного.
	for _, secret := range []string{strings.Repeat("ab", 32), "mail-key", "platega-secret", merchantID, "secret"} {
		if strings.Contains(home.raw, secret) {
			t.Errorf("the page contains %q", secret)
		}
	}
	if r := b.do(http.MethodGet, "/assets/app-1.js", nil, map[string]string{"Accept-Encoding": "gzip, br"}); r.raw != "BR" || r.header.Get("Content-Encoding") != "br" || !strings.Contains(r.header.Get("Cache-Control"), "immutable") {
		t.Errorf("asset %q %v", r.raw, r.header)
	}
	// Логотип для писем открывается из почты, остальное — только на сайте.
	for path, want := range map[string]string{"/logo-mail.png": "cross-origin", "/robots.txt": "same-origin", "/": "same-origin"} {
		if r := b.get(path); r.status != 200 || r.header.Get("Cross-Origin-Resource-Policy") != want {
			t.Errorf("%s: %d %v", path, r.status, r.header)
		}
	}
	if r := b.get("/api/legal/offer"); r.status != 200 || !strings.Contains(r.str("html"), "<h2>1. Общие положения</h2>") {
		t.Errorf("legal %d", r.status)
	}
}

// Акция появляется на страницах и исчезает без перезапуска сайта.
func TestPromoOnPages(t *testing.T) {
	s := newStand(t)
	ctx := context.Background()
	b := s.browser()
	refresh := func() {
		t.Helper()
		if err := s.app.refreshPromo(ctx); err != nil {
			t.Fatal(err)
		}
	}
	const note = "<i>Новогодняя акция: от 30 до 360 дней в подарок к покупке до 3 января включительно. Дни добавятся сами после оплаты, один раз на аккаунт. +360/90/30/180</i>"
	paths := []string{"/", "/login", "/help", "/app", "/app/plans", "/app/pay/123", "/legal/offer", "/nope"}
	shown := func(want bool) {
		t.Helper()
		for _, path := range paths {
			r := b.get(path)
			if strings.Contains(strings.ReplaceAll(r.raw, "\u00a0", " "), note) != want || strings.Contains(r.raw, `"promo":{"title":"Новогодняя акция"`) != want || strings.Contains(r.raw, "{{") {
				t.Fatalf("%s: promo shown = %t, want %t: %s", path, !want, want, r.raw[:min(len(r.raw), 300)])
			}
		}
	}
	shown(false)
	s.exec(`INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at, monthly_days, quarterly_days, semiannual_days, annual_days)
		VALUES ('newyear-2027', 'Новогодняя акция', '2020-01-01', '2027-01-04 00:00+03', 360, 90, 30, 180)`)
	refresh()
	shown(true)
	if data := b.get("/").raw; !strings.Contains(data, `"days":{"annual_360d":180,"monthly_30d":360,"quarterly_90d":90,"semiannual_180d":30}`) ||
		!strings.Contains(data, `"ends_at":"2027-01-03T21:00:00Z"`) {
		t.Fatalf("page data %s", data)
	}
	s.exec(`UPDATE purchase_bonuses SET ends_at = now()`)
	refresh()
	shown(false)
}

// Бонус на сайте: обещан до оплаты, начислен вместе с ней, второй раз не
// предлагается.
func TestPurchaseBonusOnTheSite(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at, monthly_days, quarterly_days, semiannual_days, annual_days)
		VALUES ('newyear-2027', 'Новогодняя акция', now() - interval '1 hour', now() + interval '5 days', 30, 90, 30, 30)`)
	if err := s.app.refreshPromo(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := s.browser()
	b.loginEmail("bonus@example.com")
	pay := func(plan, amount string) (order string) {
		t.Helper()
		order = b.must(b.post("/api/checkout", map[string]any{"plan_code": plan}), 200).str("id")
		var tx string
		if err := s.pool.QueryRow(context.Background(), `SELECT payment_id FROM payments WHERE order_id = $1`, order).Scan(&tx); err != nil {
			t.Fatal(err)
		}
		s.pg.mu.Lock()
		s.pg.txs[tx]["status"] = "CONFIRMED"
		s.pg.mu.Unlock()
		if code := s.callback(tx, "CONFIRMED", amount, order, "platega-secret-value-0123456789"); code != 200 {
			t.Fatalf("callback %d", code)
		}
		s.waitPaid(order)
		return order
	}
	bonus := func(order string) any { return b.must(b.get("/api/checkout/"+order), 200).body["bonus_days"] }

	first := pay("quarterly_90d", "249")
	if got := bonus(first); got != 90.0 {
		t.Fatalf("promised bonus %v", got)
	}
	s.deliverPayments()
	if got := bonus(first); got != 90.0 {
		t.Fatalf("granted bonus %v", got)
	}
	if a := b.access(); a["days_left"] != 180.0 {
		t.Fatalf("access %v", a)
	}
	if me := b.must(b.get("/api/me"), 200); me.body["bonus_spent"] != true {
		t.Fatalf("account %s", me.raw)
	}
	items := b.must(b.get("/api/history"), 200).body["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("history %v", items)
	}
	grant := items[0].(map[string]any)
	if grant["kind"] != "grant" {
		grant = items[1].(map[string]any)
	}
	if grant["source"] != "promo" || grant["days"] != 90.0 {
		t.Fatalf("history %v", items)
	}

	// Вторая покупка: дни оплаты есть, бонус не обещан и не начислен.
	second := pay("monthly_30d", "89")
	if got := bonus(second); got != nil {
		t.Fatalf("second promised bonus %v", got)
	}
	s.deliverPayments()
	if got := bonus(second); got != nil {
		t.Fatalf("second granted bonus %v", got)
	}
	if a := b.access(); a["days_left"] != 210.0 {
		t.Fatalf("access %v", a)
	}

	// Акция закончилась: отметка об использованном бонусе больше не нужна.
	s.exec(`UPDATE purchase_bonuses SET ends_at = now()`)
	if err := s.app.refreshPromo(context.Background()); err != nil {
		t.Fatal(err)
	}
	if me := b.must(b.get("/api/me"), 200); me.body["bonus_spent"] != nil {
		t.Fatalf("account after the promo %s", me.raw)
	}

	// Продление вовремя переподключения не требует, а после перерыва — требует.
	resumed := func(order string) any { return b.must(b.get("/api/checkout/"+order), 200).body["resumed"] }
	if got := resumed(second); got != nil {
		t.Fatalf("renewal in time: resumed %v", got)
	}
	s.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now() - interval '1 day'`)
	third := pay("monthly_30d", "89")
	s.deliverPayments()
	if got := resumed(third); got != true {
		t.Fatalf("access was over: resumed %v", got)
	}
}

func TestDatabaseFailureIsNotExposed(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	s.pool.Close()
	r := b.get("/api/me")
	if r.status != 503 || r.code() != "unavailable" || strings.Contains(r.raw, "pool") {
		t.Fatalf("database down: %s", r.raw)
	}
}

func TestCleanup(t *testing.T) {
	s := newStand(t)
	b := s.browser()
	b.loginEmail("a@example.com")
	s.exec(`UPDATE web_auth_challenges SET created_at = now() - interval '3 days'`)
	s.exec(`UPDATE web_rate_limits SET window_start = now() - interval '3 days'`)
	if err := s.app.cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := s.count(`SELECT count(*) FROM web_auth_challenges`) + s.count(`SELECT count(*) FROM web_rate_limits`); n != 0 {
		t.Fatalf("rows left: %d", n)
	}
	b.must(b.get("/api/history"), 200)
}
