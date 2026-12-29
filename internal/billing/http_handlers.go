package billing

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"vpn-platform/internal/common/clientip"
)

type HTTPHandlers struct {
	service *Service
}

func NewHTTPHandlers(service *Service) *HTTPHandlers {
	return &HTTPHandlers{service: service}
}

func (h *HTTPHandlers) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealthz)
	mux.HandleFunc("/webhooks/yookassa/", h.handleYooKassaWebhook)
	mux.HandleFunc("/webhooks/platega", h.handlePlategaWebhook)
	mux.HandleFunc("/checkout/success", h.handleCheckoutSuccess)
	mux.HandleFunc("/checkout/fail", h.handleCheckoutFail)
}

func (h *HTTPHandlers) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (h *HTTPHandlers) handleYooKassaWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if strings.EqualFold(strings.TrimSpace(os.Getenv("YOOKASSA_ENFORCE_IP_CHECK")), "true") {
		// Адрес отправителя за nginx — в X-Real-IP: по RemoteAddr виден шлюз
		// Docker, и проверка отклоняла бы все уведомления.
		if ip := clientip.FromRequest(r); !isTrustedYooKassaIP(ip) {
			slog.Warn("yookassa webhook rejected: sender is not in the YooKassa address list", "ip", ip.String())
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
	}

	expectedToken := strings.TrimSpace(os.Getenv("YOOKASSA_WEBHOOK_TOKEN"))
	if expectedToken == "" {
		slog.Error("YOOKASSA_WEBHOOK_TOKEN is not configured")
		http.Error(w, "webhook disabled", http.StatusServiceUnavailable)
		return
	}

	actualToken := strings.Trim(strings.TrimPrefix(r.URL.Path, "/webhooks/yookassa/"), "/")
	if actualToken == "" {
		actualToken = strings.TrimSpace(r.Header.Get("X-Webhook-Token"))
	}
	if subtle.ConstantTimeCompare([]byte(actualToken), []byte(expectedToken)) != 1 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}

	var notification yooKassaWebhookNotification
	if err := json.Unmarshal(raw, &notification); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	sum := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(sum[:])

	if err := h.service.ProcessWebhook(ctx, &notification, raw, fingerprint); err != nil {
		if errors.Is(err, ErrDuplicateWebhook) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("duplicate"))
			return
		}
		slog.Error("yookassa webhook processing failed", "err", err)
		http.Error(w, "processing error", http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleCheckoutSuccess — страница после оплаты. Возврат браузера ничего не
// доказывает: оплату подтверждает только провайдер, поэтому страница этого и не
// утверждает.
func (h *HTTPHandlers) handleCheckoutSuccess(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("Проверяем оплату. Вернитесь в Telegram-бота: он сообщит, когда платёж подтвердится."))
}

func (h *HTTPHandlers) handleCheckoutFail(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("Платеж не был завершен. Вернись в Telegram-бота и попробуй снова."))
}

// defaultYooKassaTrustedNets — актуальный официальный список подсетей YooKassa,
// с которых приходят уведомления. Источник: yookassa.ru/developers/using-api/webhooks.
// Сверять раз в квартал или при росте отказов IP-фильтра.
func defaultYooKassaTrustedNets() []string {
	return []string{
		"185.71.76.0/27",
		"185.71.77.0/27",
		"77.75.153.0/25",
		"77.75.156.11/32",
		"77.75.156.35/32",
		"77.75.154.128/25",
		"2a02:5180::/32",
	}
}

func isTrustedYooKassaIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}

	cidrs := defaultYooKassaTrustedNets()
	if raw := strings.TrimSpace(os.Getenv("YOOKASSA_TRUSTED_IPS")); raw != "" {
		parts := strings.Split(raw, ",")
		cidrs = cidrs[:0]
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				cidrs = append(cidrs, p)
			}
		}
	}

	for _, raw := range cidrs {
		if network, err := netip.ParsePrefix(raw); err == nil && network.Contains(ip) {
			return true
		}
	}
	return false
}
