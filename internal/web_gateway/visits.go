package web_gateway

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"vpn-platform/internal/sources"
)

// ============================================================================
// Откуда пришёл посетитель (internal/sources).
//
// Источник запоминается при первом открытии страницы — в cookie этого сайта, без
// сторонних счётчиков, — и попадает в базу вместе с новым аккаунтом. Более
// поздний переход его не заменяет: ответ на вопрос «откуда человек узнал о
// сервисе» — первый приход, источник которого назван.
// ============================================================================

const (
	cookieSource = "__Host-hv_from"
	sourceTTL    = 90 * 24 * time.Hour
	// usedMark — источник уже записан за аккаунтом: повторный вход из того же
	// браузера новым приходом не считается.
	usedMark = "."
	// visitFlush — как часто накопленные посещения складываются в базу.
	visitFlush   = 10 * time.Second
	visitPending = 2000
)

// visitCounter копит посещения в памяти: страницы открыты всем, и запись в базу
// на каждый запрос положила бы её простым обновлением страницы.
type visitCounter struct {
	mu     sync.Mutex
	counts map[sources.Visit]int
}

func (c *visitCounter) add(v sources.Visit) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = map[sources.Visit]int{}
	}
	if _, ok := c.counts[v]; !ok && len(c.counts) >= visitPending {
		v = sources.Visit{Kind: "other"}
	}
	c.counts[v]++
}

func (c *visitCounter) take() map[sources.Visit]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.counts
	c.counts = nil
	return out
}

// CountVisits складывает посещения в базу. Блокирующий вызов; при остановке
// записывает остаток.
func (a *App) CountVisits(ctx context.Context) {
	ticker := time.NewTicker(visitFlush)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			a.flushVisits(last)
			cancel()
			return
		case <-ticker.C:
			a.flushVisits(ctx)
		}
	}
}

func (a *App) flushVisits(ctx context.Context) {
	counts := a.visits.take()
	if len(counts) == 0 {
		return
	}
	if err := sources.AddVisits(ctx, a.pool, time.Now(), counts); err != nil {
		slog.Error("web: count visits failed", "err", err)
	}
}

// noteSource запоминает источник нового посетителя при открытии страницы.
func (a *App) noteSource(next http.Handler) http.Handler {
	own, _ := url.Parse(a.cfg.PublicURL)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.pages.exists(r.URL.Path) && isVisit(r) {
			now := time.Now().UTC()
			touch := sources.FromRequest(r, own.Hostname(), now)
			known, _, ok := readSource(r, now)
			// Первый приход без метки уступает место первому приходу с меткой.
			if !ok || (!known.Known() && touch.Known()) {
				setCookie(w, cookieSource, touch.Encode(), sourceTTL)
				a.visits.add(sources.Visit{Kind: touch.Kind, Source: touch.Source, Campaign: touch.Campaign})
			}
		}
		next.ServeHTTP(w, r)
	})
}

// handleBotLink ведёт в бота со страницы сайта. Источник посетителя передаётся в
// ссылке: иначе бот записал бы человека как пришедшего без метки.
func (a *App) handleBotLink(w http.ResponseWriter, r *http.Request) {
	t, _, ok := readSource(r, time.Now())
	if !ok {
		t = sources.Touch{Kind: sources.KindDirect}
	}
	w.Header().Set("Cache-Control", "no-store")
	//nolint:gosec // сайт всегда t.me, а в метке после StartParam — только A-Z, a-z, 0-9, _ и -
	http.Redirect(w, r, "https://t.me/"+a.cfg.BotUsername+"?start="+t.StartParam(), http.StatusFound)
}

// isVisit — страницу открыл человек, который ещё не вошёл. Возврат с оплаты и
// подключение по кнопке из бота приходами не считаются.
func isVisit(r *http.Request) bool {
	if r.Method != http.MethodGet || cookieToken(r, cookieSession) != "" {
		return false
	}
	if r.URL.Path == "/connect" || strings.HasPrefix(r.URL.Path, "/app/pay/") {
		return false
	}
	if dest := r.Header.Get("Sec-Fetch-Dest"); dest != "" && dest != "document" {
		return false
	}
	if r.Header.Get("Purpose") == "prefetch" || strings.Contains(r.Header.Get("Sec-Purpose"), "prefetch") {
		return false
	}
	ua := strings.ToLower(r.UserAgent())
	for _, s := range []string{"bot", "crawl", "spider", "preview", "monitor", "curl", "wget", "python", "http-client", "headless"} {
		if strings.Contains(ua, s) {
			return false
		}
	}
	return ua != ""
}

func readSource(r *http.Request, now time.Time) (t sources.Touch, used, ok bool) {
	c, err := r.Cookie(cookieSource)
	if err != nil || len(c.Value) > 2048 {
		return sources.Touch{}, false, false
	}
	value, used := strings.CutPrefix(c.Value, usedMark)
	t, ok = sources.Decode(value, now)
	return t, used, ok
}

// recordSource записывает источник за аккаунтом, в который вошли. created — вход
// создал аккаунт: тогда это его первый приход. Ошибка входу не мешает.
func (a *App) recordSource(ctx context.Context, r *request, accountID int64, created bool) {
	now := time.Now().UTC()
	t, used, ok := readSource(r.Request, now)
	if !ok {
		t = sources.Touch{Kind: sources.KindDirect, Channel: sources.Site, At: now}
	}
	if !created && (used || !t.Known()) {
		return
	}
	if err := sources.Record(ctx, a.pool, accountID, t); err != nil {
		slog.Error("web: record traffic source failed", "err", err)
		return
	}
	setCookie(r.w, cookieSource, usedMark+t.Encode(), sourceTTL)
}
