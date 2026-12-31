//go:build integration

package crypto_billing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Оплата криптой на настоящей базе: деньги, о которых сообщили поздно, не так
// или не сообщили вовсе, не теряются и не засчитываются дважды.

const (
	testToken   = "app-token"
	testWebhook = "url-secret"
)

type fakeCryptoBot struct {
	mu       sync.Mutex
	next     int64
	invoices map[int64]map[string]any
	wrapped  bool
}

func (f *fakeCryptoBot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Crypto-Pay-API-Token") != testToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var result any
	switch {
	case strings.HasSuffix(r.URL.Path, "/createInvoice"):
		var in map[string]any
		_ = json.NewDecoder(r.Body).Decode(&in)
		f.next++
		inv := map[string]any{"invoice_id": f.next, "status": "active", "currency_type": "crypto", "asset": in["asset"],
			"amount": in["amount"], "payload": in["payload"], "bot_invoice_url": "https://t.me/CryptoBot?start=x"}
		f.invoices[f.next] = inv
		result = inv
	case strings.HasSuffix(r.URL.Path, "/getInvoices"):
		items := []any{}
		for _, id := range strings.Split(r.URL.Query().Get("invoice_ids"), ",") {
			var n int64
			_, _ = fmt.Sscan(id, &n)
			if inv := f.invoices[n]; inv != nil {
				items = append(items, inv)
			}
		}
		result = items
		if f.wrapped {
			result = map[string]any{"items": items}
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
}

type cryptoEnv struct {
	t    *testing.T
	pool *pgxpool.Pool
	bot  *fakeCryptoBot
	svc  *Service
	http http.Handler
}

func newCryptoEnv(t *testing.T) *cryptoEnv {
	pool := testdb.New(t)
	bot := &fakeCryptoBot{invoices: map[int64]map[string]any{}}
	srv := httptest.NewServer(bot)
	t.Cleanup(srv.Close)
	t.Setenv("CRYPTOBOT_API_TOKEN", testToken)
	t.Setenv("CRYPTOBOT_WEBHOOK_TOKEN", testWebhook)
	t.Setenv("CRYPTOBOT_API_BASE", srv.URL)
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(cfg, NewRepository(pool), NewCryptoBotClient(cfg.APIBase, cfg.APIToken), nil)
	mux := http.NewServeMux()
	NewHTTPHandlers(svc, cfg).Register(mux)
	return &cryptoEnv{t: t, pool: pool, bot: bot, svc: svc, http: mux}
}

// order создаёт счёт и возвращает его номер у CryptoBot.
func (e *cryptoEnv) order(command string) int64 {
	e.t.Helper()
	if err := e.svc.HandleCreateCheckout(context.Background(), &kafkacontracts.CreateCryptoCheckoutCommand{
		Type: kafkacontracts.CryptoCommandCreateCheckout, CommandID: command, TelegramID: 500, PlanCode: kafkacontracts.PlanCodeMonthly,
	}); err != nil {
		e.t.Fatal(err)
	}
	return e.bot.next
}

func (e *cryptoEnv) webhook(id int64, sent time.Time, change map[string]any) int {
	inv := map[string]any{}
	for k, v := range e.bot.invoices[id] {
		inv[k] = v
	}
	inv["status"] = "paid"
	for k, v := range change {
		inv[k] = v
	}
	body, _ := json.Marshal(map[string]any{"update_id": 1, "update_type": "invoice_paid", "request_date": sent.UTC().Format(time.RFC3339), "payload": inv})
	key := sha256.Sum256([]byte(testToken))
	mac := hmac.New(sha256.New, key[:])
	mac.Write(body)
	r := httptest.NewRequest("POST", "/webhooks/cryptobot/"+testWebhook, strings.NewReader(string(body)))
	r.Header.Set("crypto-pay-api-signature", hex.EncodeToString(mac.Sum(nil)))
	w := httptest.NewRecorder()
	e.http.ServeHTTP(w, r)
	return w.Code
}

func (e *cryptoEnv) want(what string, status string, credited int) {
	e.t.Helper()
	var got string
	var n int
	if err := e.pool.QueryRow(context.Background(), `
		SELECT (SELECT status FROM crypto_invoices ORDER BY id DESC LIMIT 1),
		       (SELECT count(*) FROM event_outbox WHERE event_type LIKE '%payment%succeeded%')`).Scan(&got, &n); err != nil {
		e.t.Fatal(err)
	}
	if got != status || n != credited {
		e.t.Fatalf("%s: status %q credited %d, want %q %d", what, got, n, status, credited)
	}
}

func TestLateWebhookIsStillCredited(t *testing.T) {
	e := newCryptoEnv(t)
	id := e.order("c1")
	// Сервис не отвечал двое суток: CryptoBot прислал весть с прежней датой.
	if code := e.webhook(id, time.Now().Add(-48*time.Hour), nil); code != 200 {
		t.Fatalf("http %d", code)
	}
	e.want("late webhook", "paid", 1)
	// Повтор — тем же телом и другим — второй раз не засчитывается.
	e.webhook(id, time.Now().Add(-48*time.Hour), nil)
	e.webhook(id, time.Now(), nil)
	e.want("repeats", "paid", 1)
}

func TestInvoiceIDLostByCrashIsAdopted(t *testing.T) {
	e := newCryptoEnv(t)
	id := e.order("c1")
	// Сервис упал между созданием счёта и записью его номера.
	if _, err := e.pool.Exec(context.Background(), `UPDATE crypto_invoices SET invoice_id='', status='failed'`); err != nil {
		t.Fatal(err)
	}
	if code := e.webhook(id, time.Now(), nil); code != 200 {
		t.Fatalf("http %d", code)
	}
	e.want("adopted", "paid", 1)
	// Чужой номер заказа к своему счёту не подставить.
	other := e.order("c2")
	e.bot.invoices[99] = map[string]any{"invoice_id": 99, "asset": "USDT", "amount": "2.00", "payload": e.bot.invoices[other]["payload"]}
	if code := e.webhook(99, time.Now(), nil); code != http.StatusUnprocessableEntity {
		t.Fatalf("unknown invoice: http %d", code)
	}
	e.want("unknown invoice", "active", 1)
}

func TestWrongAmountWaitsForTheOperator(t *testing.T) {
	for name, change := range map[string]map[string]any{
		"amount":        {"amount": "0.01"},
		"asset":         {"asset": "TON"},
		"fiat currency": {"currency_type": "fiat", "fiat": "USD", "asset": nil, "paid_asset": "USDT"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCryptoEnv(t)
			if code := e.webhook(e.order("c1"), time.Now(), change); code != 200 {
				t.Fatalf("http %d", code)
			}
			e.want(name, "review_required", 0)
		})
	}
}

func TestReconciliationFindsPaidInvoices(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		e := newCryptoEnv(t)
		e.bot.wrapped = wrapped
		id := e.order("c1")
		pass := func() {
			if err := e.svc.ReconcileInvoices(context.Background(), 100); err != nil {
				t.Fatal(err)
			}
		}
		age := func() {
			if _, err := e.pool.Exec(context.Background(), `UPDATE crypto_invoices SET created_at = now() - interval '1 hour'`); err != nil {
				t.Fatal(err)
			}
		}
		e.bot.invoices[id]["status"] = "paid"
		pass()
		e.want("a fresh invoice is left to the webhook", "active", 0)
		age()
		pass()
		pass()
		e.want("reconciled", "paid", 1)
		e.webhook(id, time.Now(), nil)
		e.want("webhook after reconciliation", "paid", 1)

		id = e.order("c2")
		age()
		pass()
		e.want("still waiting", "active", 1)
		e.bot.invoices[id]["status"] = "expired"
		pass()
		e.want("expired", "expired", 1)
		// Оплатили в последнюю минуту: весть о деньгах сильнее записи «просрочен».
		e.webhook(id, time.Now(), nil)
		e.want("paid after all", "paid", 2)
	}
}

func TestWebhookNeedsTheSignature(t *testing.T) {
	e := newCryptoEnv(t)
	id := e.order("c1")
	body := fmt.Sprintf(`{"update_type":"invoice_paid","payload":{"invoice_id":%d,"status":"paid"}}`, id)
	for name, sig := range map[string]string{"none": "", "wrong": strings.Repeat("ab", 32)} {
		r := httptest.NewRequest("POST", "/webhooks/cryptobot/"+testWebhook, strings.NewReader(body))
		if sig != "" {
			r.Header.Set("crypto-pay-api-signature", sig)
		}
		w := httptest.NewRecorder()
		e.http.ServeHTTP(w, r)
		if w.Code < 400 {
			t.Errorf("%s signature: http %d", name, w.Code)
		}
	}
	e.want("forged", "active", 0)
}
