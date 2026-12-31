package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

func TestGateDropsAFloodAndRecovers(t *testing.T) {
	g, now := newChatGates(), time.Unix(1000, 0)
	g.now = func() time.Time { return now }
	count := func(n int) (pass, warn, drop int) {
		for range n {
			leave, v := g.enter(7)
			switch v {
			case gatePass:
				pass++
				leave()
			case gateWarn:
				warn++
			default:
				drop++
			}
		}
		return pass, warn, drop
	}
	if p, w, d := count(100); p != gateBurst || w != 1 || d != 100-gateBurst-1 {
		t.Fatalf("flood: pass=%d warn=%d drop=%d", p, w, d)
	}
	// Другие люди этого не замечают.
	if leave, v := g.enter(8); v != gatePass {
		t.Fatalf("another chat: %v", v)
	} else {
		leave()
	}
	now = now.Add(3 * time.Second)
	if p, w, _ := count(10); p != 3 || w != 0 {
		t.Fatalf("after 3 s: pass=%d warn=%d", p, w)
	}
	// Успокоился — следующий всплеск снова сопровождается одним предупреждением.
	now = now.Add(time.Minute)
	if p, w, _ := count(30); p != gateBurst || w != 1 {
		t.Fatalf("after a minute: pass=%d warn=%d", p, w)
	}
}

// Сообщения одного чата выполняются по одному, а уборка не ломает очередь.
func TestGateQueuesOneChat(t *testing.T) {
	g := newChatGates()
	var running, most atomic.Int32
	var clock atomic.Int64
	g.now = func() time.Time { return time.Unix(clock.Add(3600), 0) } // каждый вызов — час спустя
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			leave, v := g.enter(1)
			if v != gatePass {
				t.Errorf("verdict %v", v)
				return
			}
			if n := running.Add(1); n > most.Load() {
				most.Store(n)
			}
			g.clean()
			time.Sleep(time.Millisecond)
			running.Add(-1)
			leave()
		})
	}
	wg.Wait()
	if most.Load() != 1 {
		t.Fatalf("%d messages of one chat were handled together", most.Load())
	}
	g.clean()
	if len(g.chats) != 0 {
		t.Fatalf("%d idle chats are kept", len(g.chats))
	}
}

func TestRepeatedUpdateIsHandledOnce(t *testing.T) {
	app, ft, _ := newTestApp(t)
	app.ctx = context.Background()
	u := privateText(btnMainMenu)
	u.UpdateID = 41
	app.dispatch(u)
	app.dispatch(u)
	if n := len(ft.sent("sendMessage")); n != 1 {
		t.Fatalf("answers: %d", n)
	}
}

func TestPanicOnOneUpdateDoesNotStopTheBot(t *testing.T) {
	app, ft, _ := newTestApp(t)
	app.ctx = context.Background()
	store := app.stateStore
	app.stateStore = nil // обработчик упадёт
	app.dispatch(privateText(btnMainMenu))
	app.stateStore = store
	app.dispatch(privateText(btnMainMenu))
	if n := len(ft.sent("sendMessage")); n != 1 {
		t.Fatalf("answers after the panic: %d", n)
	}
}

// Токен бота — часть адреса запроса, и в журнал он попадать не должен.
func TestTelegramErrorsHideTheToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			_, _ = w.Write([]byte(`{"ok":true,"result":{"id":1,"is_bot":true,"username":"b"}}`))
			return
		}
		panic(http.ErrAbortHandler)
	}))
	defer srv.Close()
	bot, err := tgbotapi.NewBotAPIWithClient("123:SECRET", srv.URL+"/bot%s/%s", newTelegramHTTP())
	if err != nil {
		t.Fatal(err)
	}
	_, err = bot.Send(tgbotapi.NewMessage(1, "x"))
	if err == nil || strings.Contains(err.Error(), "SECRET") || !strings.Contains(err.Error(), "telegram:sendMessage") {
		t.Fatalf("error: %v", err)
	}
	if o, reason, _ := classifySend(err); o != sendUncertain || reason != "no_response" {
		t.Fatalf("lost answer is classified as %v %q", o, reason)
	}

	// Соединения нет — запрос точно не ушёл, и вид ошибки виден сквозь замену.
	addr := srv.URL
	srv.Close()
	bot.SetAPIEndpoint(addr + "/bot%s/%s")
	_, err = bot.Send(tgbotapi.NewMessage(1, "x"))
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("error: %v", err)
	}
	if o, reason, _ := classifySend(err); o != sendNotAccepted || reason != "no_connection" {
		t.Fatalf("no connection is classified as %v %q", o, reason)
	}
}

func TestProxyFailureMeansNotSent(t *testing.T) {
	proxy := &url.URL{Scheme: "http", Host: "127.0.0.1:1"}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}
	resp, err := client.Get("https://telegram.invalid/bot1:T/sendMessage")
	if err == nil {
		_ = resp.Body.Close()
	}
	var op *net.OpError
	if !errors.As(err, &op) || op.Op != "proxyconnect" {
		t.Fatalf("unexpected error %v", err)
	}
	if o, _, _ := classifySend(err); o != sendNotAccepted {
		t.Fatalf("classified as %v", o)
	}
}

func TestWebhookSecretIsNeverEmpty(t *testing.T) {
	if got := webhookSecret("configured", "1:T"); got != "configured" {
		t.Fatalf("configured secret ignored: %q", got)
	}
	a, b := webhookSecret("", "1:T"), webhookSecret("", "2:T")
	if len(a) != 64 || a == b || a != webhookSecret("", "1:T") || strings.Contains(a, "1:T") {
		t.Fatalf("derived secrets %q %q", a, b)
	}
}

// Уведомление, которое Telegram не принимает, не должно останавливать остальные.
func TestNotificationFailures(t *testing.T) {
	body := func(s string) *string { return &s }
	for name, tc := range map[string]struct {
		fail  *string
		want  string // "", postpone, reject, retry
		sends int
	}{
		"rate limit":     {body(`{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 7","parameters":{"retry_after":7}}`), "postpone", 1},
		"bad markup":     {body(`{"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}`), "reject", 2},
		"blocked":        {body(`{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`), "", 1},
		"token revoked":  {body(`{"ok":false,"error_code":401,"description":"Unauthorized"}`), "postpone", 1},
		"telegram error": {body(`{"ok":false,"error_code":502,"description":"Bad Gateway"}`), "retry", 1},
		"answer is lost": {body(""), "retry", 1},
	} {
		t.Run(name, func(t *testing.T) {
			app, ft, _ := newTestApp(t)
			ft.set(func(ft *fakeTelegram) { ft.fail = tc.fail })
			err := app.sendKafkaNotificationToUser(context.Background(), &kafkacontracts.TgNotification{
				TelegramID: testChat, Message: "*Оплата прошла", ParseMode: "Markdown"})
			got := ""
			switch {
			case err == nil:
			case strings.Contains(errorKind(err), "postponed"):
				got = "postpone"
			case strings.Contains(errorKind(err), "rejected"):
				got = "reject"
			default:
				got = "retry"
			}
			if got != tc.want || len(ft.sent("sendMessage")) != tc.sends {
				t.Fatalf("got %q after %d sends: %v", got, len(ft.sent("sendMessage")), err)
			}
			if tc.want == "reject" {
				if mode := ft.last(t).Params["parse_mode"]; mode != "" {
					t.Fatalf("the second try keeps the markup %q", mode)
				}
			}
		})
	}
}

// errorKind — вид ошибки для консьюмера: его внутренние типы отсюда не видны.
func errorKind(err error) string {
	for ; err != nil; err = errors.Unwrap(err) {
		if s := typeName(err); strings.Contains(s, "postponed") || strings.Contains(s, "rejected") {
			return s
		}
	}
	return ""
}

func typeName(v any) string { return fmt.Sprintf("%T", v) }
