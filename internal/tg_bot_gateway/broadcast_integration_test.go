//go:build integration

package tg_bot_gateway

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// Рассылка всем: каждому не больше одного сообщения, отказ одного не мешает
// остальным, перезапуск и частота не теряют получателей.

const (
	blockedAnswer = `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`
	rateAnswer    = `{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 7","parameters":{"retry_after":7}}`
	markupAnswer  = `{"ok":false,"error_code":400,"description":"Bad Request: can't parse entities: Unsupported start tag \"x\""}`
)

func newBroadcast(t *testing.T, users int) *dbEnv {
	e := newDBEnv(t)
	for i := range users {
		e.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, 5001+i)
	}
	e.exec(`INSERT INTO bot_broadcasts (name, message, buy_button, expires_at)
		VALUES ('newyear', '🎄 <b>30 дней</b> в подарок', '🎁 Выбрать тариф', now() + interval '1 day')`)
	e.exec(`INSERT INTO bot_broadcast_recipients (broadcast, telegram_id) SELECT 'newyear', telegram_id FROM telegram_users`)
	return e
}

// step отправляет очередное сообщение; idle — отправлять больше нечего.
func (e *dbEnv) step() (wait time.Duration, idle bool) {
	e.t.Helper()
	wait, err := e.broadcastNext(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	return wait, wait == broadcastIdle
}

func (e *dbEnv) drain() {
	e.t.Helper()
	for range 1000 {
		if _, idle := e.step(); idle {
			return
		}
	}
	e.t.Fatal("the broadcast does not end")
}

// journal — «статус/причина=число» по рассылке и её собственное состояние.
func (e *dbEnv) journal() string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), `
		SELECT (SELECT status FROM bot_broadcasts WHERE name = 'newyear') || ': ' ||
		       COALESCE((SELECT string_agg(k || '=' || n, ' ' ORDER BY k) FROM (
		           SELECT status || CASE WHEN reason <> '' THEN '/' || reason ELSE '' END AS k, count(*) AS n
		           FROM bot_broadcast_recipients WHERE broadcast = 'newyear' GROUP BY 1) t), '')`).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

// sentTo — сколько раз Telegram получил сообщение для каждого чата.
func (e *dbEnv) sentTo() map[string]int {
	out := map[string]int{}
	for _, m := range e.ft.sent("sendMessage") {
		out[m.Params["chat_id"]]++
	}
	return out
}

func TestBroadcastReachesEveryoneOnce(t *testing.T) {
	e := newBroadcast(t, 6)
	e.ft.set(func(ft *fakeTelegram) { ft.failTo = map[string]string{"5002": blockedAnswer, "5004": ""} }) // заблокировал; ответ потерян
	e.drain()
	if got, want := e.journal(), "done: rejected/telegram_403=1 sent=4 uncertain/no_response=1"; got != want {
		t.Fatalf("journal %q, want %q", got, want)
	}
	e.drain() // повторный обход ничего не отправляет
	counts := e.sentTo()
	// Потерянный ответ клиент HTTP мог повторить сам только до отправки тела.
	for id := range 6 {
		if chat := fmt.Sprint(5001 + id); counts[chat] < 1 || (counts[chat] > 1 && chat != "5004") {
			t.Fatalf("messages per chat %v", counts)
		}
	}
	msg := e.ft.sent("sendMessage")[0]
	if msg.Params["parse_mode"] != "HTML" || !strings.Contains(msg.Params["reply_markup"], `"callback_data":"a:buy"`) ||
		!strings.Contains(msg.Params["reply_markup"], "Выбрать тариф") {
		t.Fatalf("message %v", msg.Params)
	}
	if n := e.count(`SELECT count(*) FROM accounts WHERE bot_blocked_at IS NOT NULL AND telegram_id = 5002`); n != 1 {
		t.Fatal("the block is not saved")
	}
	if n := e.count(`SELECT count(*) FROM bot_broadcast_recipients WHERE status = 'sent' AND message_id = 1`); n != 4 {
		t.Fatalf("message ids are saved for %d", n)
	}
}

func TestBroadcastSurvivesRateLimitAndRestart(t *testing.T) {
	e := newBroadcast(t, 4)
	e.step()
	body := rateAnswer
	e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
	if wait, _ := e.step(); wait < 7*time.Second {
		t.Fatalf("wait %s", wait)
	}
	if got := e.journal(); got != "active: pending=2 pending/rate_limited=1 sent=1" {
		t.Fatalf("journal %q", got)
	}
	e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
	// Перезапуск посреди отправки: сообщение могло дойти, второй раз не шлём.
	e.exec(`UPDATE bot_broadcast_recipients SET status = 'sending' WHERE telegram_id = 5003`)
	if err := e.closeInterruptedBroadcasts(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.drain()
	if got := e.journal(); got != "done: sent=3 uncertain/restart=1" {
		t.Fatalf("journal %q", got)
	}
	if counts := e.sentTo(); counts["5003"] != 0 || counts["5001"] != 1 || counts["5004"] != 1 {
		t.Fatalf("messages per chat %v", counts)
	}
}

// Ошибка в самом сообщении: рассылка останавливается на первом получателе, а
// после исправления доходит всем.
func TestBroadcastStopsOnBrokenMessage(t *testing.T) {
	e := newBroadcast(t, 3)
	body := markupAnswer
	e.ft.set(func(ft *fakeTelegram) { ft.fail = &body })
	e.drain()
	if got := e.journal(); got != "stopped: pending=3" || len(e.ft.sent("sendMessage")) != 1 {
		t.Fatalf("journal %q, messages %d", got, len(e.ft.sent("sendMessage")))
	}
	if n := e.count(`SELECT count(*) FROM bot_broadcasts WHERE error LIKE '%parse entities%'`); n != 1 {
		t.Fatal("the reason is not saved")
	}
	e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
	e.exec(`UPDATE bot_broadcasts SET status = 'active', message = 'ok'`)
	e.drain()
	if got := e.journal(); got != "done: sent=3" {
		t.Fatalf("journal %q", got)
	}
}

// Кнопка сайта ведёт по адресу из настроек бота. Без адреса рассылка
// останавливается: сообщение без обещанной кнопки людям не уходит.
func TestBroadcastSiteButton(t *testing.T) {
	e := newBroadcast(t, 3)
	e.exec(`UPDATE bot_broadcasts SET site_button = '🌐 Открыть сайт'`)
	site := e.site
	e.site = nil
	e.drain()
	if got := e.journal(); got != "stopped: pending=3" || len(e.ft.sent("sendMessage")) != 0 {
		t.Fatalf("journal %q, messages %d", got, len(e.ft.sent("sendMessage")))
	}
	if n := e.count(`SELECT count(*) FROM bot_broadcasts WHERE error LIKE '%WEB_PUBLIC_URL%'`); n != 1 {
		t.Fatal("the reason is not saved")
	}

	e.site = site
	e.exec(`UPDATE bot_broadcasts SET status = 'active', error = ''`)
	e.step()
	e.exec(`UPDATE bot_broadcasts SET buy_button = ''`)
	e.step()
	e.exec(`UPDATE bot_broadcasts SET site_button = ''`)
	e.drain()
	if got := e.journal(); got != "done: sent=3" {
		t.Fatalf("journal %q", got)
	}
	const siteRow = `[{"text":"🌐 Открыть сайт","url":"https://house.example/"}]`
	for i, want := range []string{
		`{"inline_keyboard":[[{"text":"🎁 Выбрать тариф","callback_data":"a:buy"}],` + siteRow + `]}`,
		`{"inline_keyboard":[` + siteRow + `]}`,
		``,
	} {
		if got := e.ft.sent("sendMessage")[i].Params["reply_markup"]; got != want {
			t.Errorf("message %d: keyboard %s, want %s", i, got, want)
		}
	}
}

func TestBroadcastStopAndExpiry(t *testing.T) {
	e := newBroadcast(t, 3)
	e.step()
	e.exec(`UPDATE bot_broadcasts SET status = 'stopped'`)
	e.drain()
	if got := e.journal(); got != "stopped: pending=2 sent=1" {
		t.Fatalf("journal %q", got)
	}
	e.exec(`UPDATE bot_broadcasts SET status = 'active', expires_at = now()`)
	e.drain()
	if got := e.journal(); got != "done: expired=2 sent=1" || len(e.ft.sent("sendMessage")) != 1 {
		t.Fatalf("journal %q", got)
	}
}

// Два экземпляра бота: каждому получателю всё равно одно сообщение.
func TestBroadcastFromTwoInstances(t *testing.T) {
	e := newBroadcast(t, 40)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				wait, err := e.broadcastNext(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if wait == broadcastIdle {
					return
				}
			}
		})
	}
	wg.Wait()
	e.drain()
	if got := e.journal(); got != "done: sent=40" {
		t.Fatalf("journal %q", got)
	}
	for chat, n := range e.sentTo() {
		if n != 1 {
			t.Fatalf("chat %s got %d messages", chat, n)
		}
	}
}
