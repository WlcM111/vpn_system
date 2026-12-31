package web_gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/clientip"
	commonmetrics "vpn-platform/internal/common/metrics"
	"vpn-platform/internal/promo"
	"vpn-platform/internal/webauth"

	"github.com/jackc/pgx/v5/pgxpool"
)

// jsonPublisher отправляет команду в топик Kafka.
type jsonPublisher interface {
	PublishJSON(ctx context.Context, topic, key string, v any) error
}

// App — сайт.
type App struct {
	cfg       Config
	pool      *pgxpool.Pool
	accounts  *accounts.Repository
	auth      *webauth.Repository
	limits    *limiter
	mail      mailSender
	publisher jsonPublisher
	pages     *pages
	// promo — акция, которая сейчас на страницах; nil — её нет.
	promo  atomic.Pointer[promo.Promo]
	visits visitCounter
}

// New собирает приложение и загружает страницы.
func New(cfg Config, pool *pgxpool.Pool, publisher jsonPublisher) (*App, error) {
	a := &App{
		cfg:       cfg,
		pool:      pool,
		accounts:  accounts.NewRepository(pool),
		auth:      webauth.NewRepository(pool, cfg.Keys),
		limits:    &limiter{pool: pool, keys: cfg.Keys},
		mail:      newSMTPBZ(cfg.Mail),
		publisher: publisher,
	}
	var err error
	if a.pages, err = loadPages(cfg); err != nil {
		return nil, err
	}
	// Дальше за акцией следит WatchPromo; без базы сайт запустится и без неё.
	if err := a.refreshPromo(context.Background()); err != nil {
		slog.Error("web: check the promo failed", "err", err)
	}
	return a, nil
}

// Handler — все маршруты сервиса.
func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()

	// Чтение и действия без входа.
	mux.Handle("GET /api/me", a.api(a.handleMe))
	mux.Handle("GET /api/legal/{key}", a.api(a.handleLegal))
	mux.Handle("POST /api/auth/email/start", a.api(a.handleEmailLogin))
	mux.Handle("POST /api/auth/telegram/start", a.api(a.handleTelegramLogin))
	mux.Handle("GET /api/auth/challenge/{id}", a.api(a.handleChallenge))
	mux.Handle("POST /api/auth/resend", a.api(a.handleResend))
	mux.Handle("POST /api/auth/cancel", a.api(a.handleCancelChallenge))
	mux.Handle("POST /api/auth/verify", a.api(a.handleVerify))
	mux.Handle("POST /api/connect/open", a.api(a.handleOpenTicket))
	mux.Handle("POST /api/connect/status", a.api(a.handleConnectStatus))

	// Только для вошедшего.
	mux.Handle("POST /api/auth/logout", a.api(a.signedIn(a.handleLogout)))
	mux.Handle("POST /api/reauth/start", a.api(a.signedIn(a.handleReauth)))
	mux.Handle("POST /api/link/email/start", a.api(a.signedIn(a.handleLinkEmail)))
	mux.Handle("POST /api/link/telegram/start", a.api(a.signedIn(a.handleLinkTelegram)))
	mux.Handle("GET /api/sessions", a.api(a.signedIn(a.handleSessions)))
	mux.Handle("POST /api/sessions/revoke", a.api(a.signedIn(a.handleRevokeSessions)))
	mux.Handle("POST /api/settings/tips", a.api(a.signedIn(a.handleTips)))
	mux.Handle("POST /api/trial", a.api(a.signedIn(a.handleTrial)))
	mux.Handle("POST /api/access/link", a.api(a.signedIn(a.handleAccessLink)))
	mux.Handle("POST /api/access/rotate", a.api(a.signedIn(a.handleRotate)))
	mux.Handle("GET /api/commands/{id}", a.api(a.signedIn(a.handleCommand)))
	mux.Handle("GET /api/devices", a.api(a.signedIn(a.handleDevices)))
	mux.Handle("POST /api/devices/disconnect", a.api(a.signedIn(a.handleDeviceDisconnect)))
	mux.Handle("POST /api/devices/restore", a.api(a.signedIn(a.handleDeviceRestore)))
	mux.Handle("POST /api/devices/renewal", a.api(a.signedIn(a.handlePlaceRenewal)))
	mux.Handle("POST /api/devices/checkout", a.api(a.signedIn(a.handlePlaceCheckout)))
	mux.Handle("POST /api/checkout", a.api(a.signedIn(a.handleCheckout)))
	mux.Handle("GET /api/checkout/{id}", a.api(a.signedIn(a.handleCheckoutStatus)))
	mux.Handle("GET /api/history", a.api(a.signedIn(a.handleHistory)))
	mux.Handle("GET /api/friends", a.api(a.signedIn(a.handleFriends)))
	mux.Handle("POST /api/friends/redeem", a.api(a.signedIn(a.handleRedeem)))
	for _, method := range []string{"GET", "POST"} {
		mux.Handle(method+" /api/", a.api(func(*request) (any, error) { return nil, errNotFound }))
	}

	mux.HandleFunc("GET /go/bot", a.handleBotLink)
	mux.Handle("GET /", a.noteSource(a.pages))
	return observe(a.securityHeaders(a.recoverer(mux)))
}

// observe считает запросы по шаблону маршрута. Адрес для метки не годится: на
// открытом сайте их бесконечно много, а в некоторых — номера заказов.
func observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if _, path, ok := strings.Cut(route, " "); ok {
			route = path
		}
		commonmetrics.HTTPRequestsTotal.WithLabelValues(route, r.Method, strconv.Itoa(rec.status)).Inc()
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// request — запрос к API.
type request struct {
	*http.Request
	w       http.ResponseWriter
	session *session
}

// decode читает тело запроса. Лишние поля и второй объект — ошибка.
func (r *request) decode(dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(r.w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errBadRequest
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errBadRequest
	}
	return nil
}

func (r *request) network() string { return clientip.Network(clientip.FromRequest(r.Request)) }
func (r *request) address() string { return clientip.Address(clientip.FromRequest(r.Request)) }

// apiError — ответ с ошибкой. Code читает интерфейс, Message — человек.
type apiError struct {
	Status  int            `json:"-"`
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

func (e *apiError) Error() string { return e.Code }

func (e *apiError) with(key string, v any) *apiError {
	out := *e
	out.Details = map[string]any{}
	for k, old := range e.Details {
		out.Details[k] = old
	}
	out.Details[key] = v
	return &out
}

var (
	errBadRequest = &apiError{Status: 400, Code: "bad_request", Message: "Запрос составлен неверно. Обновите страницу и попробуйте ещё раз."}
	errForbidden  = &apiError{Status: 403, Code: "forbidden", Message: "Запрос отклонён. Обновите страницу и попробуйте ещё раз."}
	errNotFound   = &apiError{Status: 404, Code: "not_found", Message: "Такой страницы или записи нет."}
	errSignedOut  = &apiError{Status: 401, Code: "signed_out", Message: "Войдите в аккаунт, чтобы продолжить."}
	errTooMany    = &apiError{Status: 429, Code: "too_many", Message: "Слишком много запросов подряд. Подождите немного и попробуйте снова."}
	errBusy       = &apiError{Status: 503, Code: "unavailable", Message: "Сервис временно недоступен. Попробуйте ещё раз через минуту."}
)

// api оборачивает обработчик: защита от межсайтовых запросов, сессия, JSON.
func (a *App) api(fn func(*request) (any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 14*time.Second)
		defer cancel()
		req := &request{Request: r.WithContext(ctx), w: w}

		out, err := func() (any, error) {
			if r.Method != http.MethodGet && !a.sameOrigin(r) {
				return nil, errForbidden
			}
			var err error
			if req.session, err = a.loadSession(ctx, r); err != nil {
				return nil, err
			}
			return fn(req)
		}()
		if err != nil {
			a.writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	})
}

// signedIn пропускает только вошедшего.
func (a *App) signedIn(fn func(*request) (any, error)) func(*request) (any, error) {
	return func(r *request) (any, error) {
		if r.session == nil {
			return nil, errSignedOut
		}
		return fn(r)
	}
}

// sameOrigin защищает от запросов с чужих сайтов. Cookie с SameSite=Lax и так
// не уходит с чужим POST; проверка нужна на случай браузера без этой защиты.
// JSON и собственный заголовок не отправить обычной формой, а для запроса
// скриптом браузер сначала спросит разрешение, которого сервис не даёт.
func (a *App) sameOrigin(r *http.Request) bool {
	if r.Header.Get("X-House-Request") != "1" || !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		return false
	}
	switch origin := r.Header.Get("Origin"); origin {
	case a.cfg.PublicURL:
		return true
	case "", "null":
		return r.Header.Get("Sec-Fetch-Site") == "same-origin"
	default:
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		v = struct{}{}
	}
	_ = json.NewEncoder(w).Encode(v)
}

// writeError отвечает известной ошибкой, а неизвестную прячет за «временно
// недоступно»: подробности — только в логе.
func (a *App) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var known *apiError
	if !errors.As(err, &known) {
		if errors.Is(err, context.Canceled) {
			return // браузер ушёл, отвечать некому
		}
		slog.Error("web: request failed", "method", r.Method, "route", r.Pattern, "err", err)
		known = errBusy
	}
	if known.Status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "60")
	}
	writeJSON(w, known.Status, map[string]any{"error": known})
}

// contentSecurityPolicy разрешает только собственные файлы сайта: внедрённый
// скрипт, стиль или форма не выполнятся и никуда не отправят данные.
const contentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; " +
	"font-src 'self'; connect-src 'self'; manifest-src 'self'; form-action 'self'; base-uri 'none'; " +
	"frame-ancestors 'none'; object-src 'none'"

func (a *App) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", contentSecurityPolicy)
		h.Set("Strict-Transport-Security", "max-age=31536000")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		// Адрес страницы не передаётся никому: в нём бывают номера заказов.
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		next.ServeHTTP(w, r)
	})
}

func (a *App) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(v)
				}
				slog.Error("web: panic", "route", r.Pattern, "err", fmt.Sprint(v), "stack", string(debug.Stack()))
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": errBusy})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// clientLabel — «Chrome, Windows» для писем, сообщений и списка сеансов.
// Собирается из известных слов: чужой заголовок в сообщение не попадает.
func clientLabel(r *http.Request) string {
	ua := r.UserAgent()
	has := func(s string) bool { return strings.Contains(ua, s) }
	browser := ""
	switch {
	case has("YaBrowser"):
		browser = "Яндекс Браузер"
	case has("Edg"):
		browser = "Edge"
	case has("OPR/"), has("Opera"):
		browser = "Opera"
	case has("SamsungBrowser"):
		browser = "Samsung Internet"
	case has("Firefox/"), has("FxiOS"):
		browser = "Firefox"
	case has("Chrome/"), has("CriOS"):
		browser = "Chrome"
	case has("Safari/"):
		browser = "Safari"
	}
	system := ""
	switch {
	case has("iPhone"):
		system = "iPhone"
	case has("iPad"):
		system = "iPad"
	case has("Android"):
		system = "Android"
	case has("Windows"):
		system = "Windows"
	case has("Macintosh"):
		system = "Mac"
	case has("Linux"):
		system = "Linux"
	}
	switch {
	case browser == "" && system == "":
		return "неизвестный браузер"
	case browser == "":
		return system
	case system == "":
		return browser
	}
	return browser + ", " + system
}
