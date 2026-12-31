package vpn_orchestrator

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"vpn-platform/internal/common/ratelimit"
	commonredis "vpn-platform/internal/common/redis"
	"vpn-platform/internal/devices"
)

// ============================================================================
// Заголовки подписки для Happ.
//
// Формат заголовков — из официальной документации Happ:
// https://www.happ.su/main/dev-docs/app-management
//
//	profile-title          — имя подписки, plain или "base64:" + base64(UTF-8),
//	                         не длиннее 25 символов;
//	subscription-userinfo  — одна строка, поля через "; ":
//	                         upload, download, total (байты), expire (unix).
//
// Клиент показывает слева израсходованное (upload + download), справа после
// "/" — total.
// ============================================================================

// subscriptionProfileTitle — отображаемое имя ВСЕЙ подписки.
//
// Значок ускорения относится к подписке целиком, а не к отдельным
// конфигурациям: в имена конфигураций он не добавляется.
const subscriptionProfileTitle = "⚡ House VPN"

// subscriptionAnnounce — текст объявления над списком серверов.
//
// Ограничение Happ — 200 символов отображаемого текста; текущий укладывается
// в ~120. Передаётся в base64, потому что HTTP-заголовки ограничены
// ISO-8859-1, а здесь кириллица и эмодзи.
const subscriptionAnnounce = "🤖 Бот: @vpn_house_bot\n" +
	"✉️ Поддержка: support@race-src.com\n" +
	"🚀 Держите HAPP или INCY последней версии"

// subscriptionSupportURL — синяя иконка справа в строке подписки. Для
// ссылок на Telegram Happ рисует фирменную иконку вместо обычной.
const subscriptionSupportURL = "https://t.me/vpn_house_bot"

// subscriptionWebPageURL — иконка слева, «личный кабинет». Без параметра
// иконка остаётся серой и некликабельной.
const subscriptionWebPageURL = "https://t.me/vpn_house_bot"

// cdnDisplayBytesPerNode — объём CDN-трафика, который показывается в Happ за
// каждый узел с активной CDN-конфигурацией. Итоговое total = n × это значение.
//
// ЕДИНИЦЫ. Двоичные: Happ делит полученные байты на 1024³ и подписывает
// результат как «GB». При десятичном 10^10 на экране получалось 9,31 —
// проверено на живом клиенте. 10 × 1024³ даёт ровно «10 GB».
//
// Расхождение с defaultCDNQuotaLimitBytes = 20_000_000_000 намеренное: там
// величина лимита в байтах, здесь — то, что увидит пользователь.
//
// ВНИМАНИЕ: это витрина, а НЕ лимит. Фактическое ограничение задаётся
// CDN_QUOTA_LIMIT_BYTES и здесь сознательно не используется: изменение витрины
// не должно менять тарифную политику.
const cdnDisplayBytesPerNode int64 = 10_737_418_240

// encodeProfileTitle кодирует имя подписки для HTTP-заголовка.
//
// Заголовки HTTP ограничены ISO-8859-1 (RFC 7230 §3.2.4), а «⚡» (U+26A1) в
// эту кодировку не входит: без base64 клиент получит искажённые байты.
func encodeProfileTitle(title string) string {
	return "base64:" + base64.StdEncoding.EncodeToString([]byte(title))
}

// cdnTotalBytes считает значение поля total для n узлов.
//
// n = 0 даёт 0: по соглашению subscription-userinfo это означает «объём не
// ограничен», и шкала расхода в клиенте не рисуется.
//
// Переполнение int64 недостижимо: при 10^10 байт на узел предел наступил бы
// примерно на 920 миллионах узлов.
func cdnTotalBytes(nodes int) int64 {
	if nodes <= 0 {
		return 0
	}
	return int64(nodes) * cdnDisplayBytesPerNode
}

type HTTPHandlers struct {
	service      *Service
	redis        *commonredis.Client
	localLimiter *ratelimit.Limiter
}

func NewHTTPHandlers(service *Service) *HTTPHandlers {
	return &HTTPHandlers{
		service:      service,
		redis:        commonredis.NewFromEnv(),
		localLimiter: ratelimit.New(time.Minute),
	}
}

func (h *HTTPHandlers) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealthz)
	mux.HandleFunc("/sub/", h.handleSubscriptionFeed)
	mux.HandleFunc("/s/", h.handleSubscriptionFeed)
	h.RegisterAdmin(mux)
}

func (h *HTTPHandlers) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (h *HTTPHandlers) handleSubscriptionFeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	token := strings.TrimPrefix(r.URL.Path, "/sub/")
	if token == r.URL.Path {
		token = strings.TrimPrefix(r.URL.Path, "/s/")
	}
	token = strings.Trim(strings.TrimSpace(token), "/")
	if token == "" || strings.Contains(token, "/") {
		http.NotFound(w, r)
		return
	}

	if !h.allowSubscriptionRequest(r.Context(), token) {
		w.Header().Set("Retry-After", "60")
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), subscriptionTimeout)
	defer cancel()

	res, err := h.service.RenderSubscriptionFeed(ctx, token, feedClient{
		group:  detectClientGroup(r),
		family: detectClientFamily(r),
		device: devices.IdentityFromRequest(r.Header),
	})
	if err != nil {
		h.writeFeedError(w, err)
		return
	}

	writeSubscriptionHeaders(w, res)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Body)
}

// subscriptionTimeout — на весь ответ, вместе с ожиданием узлов (KeyWait).
const subscriptionTimeout = 10 * time.Second

// writeFeedError объясняет отказ. Подписка закончилась, ссылка сменилась,
// устройству не положен доступ — ответ со статусом 200 и заглушками вместо
// серверов: на 4xx приложение сочло бы обновление неудачным и оставило бы у
// человека старые нерабочие серверы без объяснения.
//
// Сбой на нашей стороне — наоборот: 503, чтобы приложение оставило рабочие
// серверы и повторило позже. Раньше любая ошибка базы превращалась в «подписка
// закончилась», и серверы пропадали у всех, кто обновился в эту минуту.
func (h *HTTPHandlers) writeFeedError(w http.ResponseWriter, err error) {
	format := h.service.cfg.FeedFormat
	var refusal *deviceRefusal
	switch {
	case errors.Is(err, ErrAccessNotFound):
		writeNotice(w, format, unknownLinkNotice())
	case errors.Is(err, ErrAccessDenied):
		writeExpiredSubscription(w, format)
	case errors.As(err, &refusal):
		writeNotice(w, format, refusalNotice(refusal))
	default:
		slog.Error("render subscription feed failed", "err", err)
		w.Header().Set("Retry-After", "60")
		http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
	}
}

// writeSubscriptionHeaders выставляет все заголовки успешного ответа подписки.
//
// Выделено из обработчика, чтобы состав заголовков проверялся тестом без
// поднятого сервиса: ошибка здесь не роняет запрос, а тихо ломает отображение
// в клиенте — такие дефекты замечают пользователи, а не мониторинг.
func writeSubscriptionHeaders(w http.ResponseWriter, res *SubscriptionFeedResult) {
	if res.ContentType != "" {
		w.Header().Set("Content-Type", res.ContentType)
	}
	// Расход обязан обновляться при каждом обновлении подписки. Кэш здесь —
	// прямая причина «зависшей» цифры у пользователя, поэтому запрет полный:
	// no-store для CDN и прокси, no-cache и Expires для старых клиентов.
	// ETag сознательно не выставляется: ответ 304 оставил бы у клиента
	// прежние значения upload/download.
	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Profile-Title", encodeProfileTitle(subscriptionProfileTitle))
	// Интервал автообновления подписки в часах. 5 вместо суток: правки
	// манифеста маршрутизации и состава узлов доезжают до пользователей
	// в тот же день, а не на следующий.
	w.Header().Set("Profile-Update-Interval", "5")
	// Объявление над списком серверов: контакты и напоминание про версию
	// клиента. Тот же base64, что и у имени, — по той же причине.
	w.Header().Set("announce", encodeProfileTitle(subscriptionAnnounce))
	w.Header().Set("support-url", subscriptionSupportURL)
	w.Header().Set("profile-web-page-url", subscriptionWebPageURL)
	// Запрет на просмотр и редактирование параметров серверов в клиенте.
	// Применяется и к уже добавленным подпискам, и к будущим.
	//
	// Это НЕ шифрование: значения по-прежнему уходят клиенту открытым
	// текстом и видны любому, кто откроет URL подписки в браузере или
	// снимет трафик. Настройка убирает кнопки из интерфейса, не более —
	// см. раздел «Чего это не даёт» в гайде.
	// Сокрытие настроек серверов в клиенте. Разные версии Happ/Incy ждут
	// разные имена этого заголовка, поэтому отдаём оба — нераспознанный
	// игнорируется. Это НЕ шифрование: значения по-прежнему уходят клиенту
	// открытым текстом и видны в URL подписки через браузер; заголовки лишь
	// убирают кнопки просмотра в интерфейсе.
	w.Header().Set("hide-settings", "1")
	w.Header().Set("hide-servers-settings", "1")
	// Сплит-роутинг: правила приезжают клиенту вместе с подпиской и
	// применяются автоматически. Пустое значение — роутинг не настроен,
	// подписка отдаётся как обычно (fail-open).
	if res.RoutingB64 != "" {
		w.Header().Set("routing", res.RoutingB64)
	}
	w.Header().Set("X-Hwid-Active", "true")
	switch res.ClientFamily {
	case clientFamilyHapp:
		// Номер устройства в Happ можно выключить, и тогда устройство не
		// распознаётся. Заголовок держит его включённым.
		w.Header().Set("subscription-always-hwid-enable", "1")
		// По документации Happ заголовок no-limit-xhttp-enabled нельзя
		// комбинировать с no-limit-enabled — отдаём строго профильный набор.
		w.Header().Set("no-limit-xhttp-enabled", "1")
		w.Header().Set("ping-type", "proxy")
		w.Header().Set("check-url-via-proxy", "https://cp.cloudflare.com/generate_204")
		w.Header().Set("proxy-ping-mode", "keepalive")
		w.Header().Set("subscriptions-sort-type", "ping")
		w.Header().Set("subscription-ping-onopen-enabled", "1")
		w.Header().Set("subscription-autoconnect", "1")
		w.Header().Set("subscription-autoconnect-type", "lowestdelay")
	case clientFamilyIncy:
		w.Header().Set("no-limit-enabled", "1")
		if res.DefaultFragment.Enabled() {
			w.Header().Set("fragmentation-enable", "1")
			w.Header().Set("fragmentation-packets", strings.TrimSpace(res.DefaultFragment.Packets))
			w.Header().Set("fragmentation-length", strings.TrimSpace(res.DefaultFragment.Length))
			w.Header().Set("fragmentation-interval", strings.TrimSpace(res.DefaultFragment.Interval))
		}
	}
	if res.Access == nil {
		return
	}
	until := res.Access.AccessUntil
	if res.Access.Status == "grace" {
		until = res.Access.GraceUntil
	}
	if until == nil {
		return
	}
	// upload/download — только CDN-трафик за текущий период квоты
	// (Repository.SumCDNUsageForUser). total — n × объём на узел, где n
	// посчитано по фактически выданным CDN-ссылкам этого же ответа. Оба числа
	// и срок действия уходят одним заголовком, как требует документация Happ.
	w.Header().Set("Subscription-Userinfo", fmt.Sprintf(
		"upload=%d; download=%d; total=%d; expire=%d",
		res.Uplink, res.Downlink, cdnTotalBytes(res.CDNNodes), until.Unix()))
}

func (h *HTTPHandlers) allowSubscriptionRequest(ctx context.Context, token string) bool {
	limit := 30
	if raw := strings.TrimSpace(os.Getenv("SUBSCRIPTION_RATE_LIMIT_PER_MINUTE")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	// Redis недоступен или ошибка — используем локальный in-memory лимитер
	// (fail-safe вместо fail-open: грубая защита лучше, чем никакой).
	if h.redis == nil {
		return h.localLimiter.Allow(token, limit)
	}
	key := "ratelimit:subscription:" + token
	count, err := h.redis.IncrWithin(ctx, key, time.Minute)
	if err != nil {
		return h.localLimiter.Allow(token, limit)
	}
	return count <= int64(limit)
}
