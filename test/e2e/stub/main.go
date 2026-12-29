// Stub внешних сервисов для E2E-тестов: YooKassa, Platega, Telegram Bot API и
// smtp.bz. Наружу сквозной стенд не ходит, реальных платежей, писем и
// сообщений не создаёт.
//
// Каждый стаб отвечает по документированному контракту провайдера, а новое
// состояние задаёт тест через служебные адреса /stub/…, которых у провайдеров
// нет. Платёж после создания ждёт оплаты: подтверждает его либо тест, либо
// страница /pay/…, на которую попадает покупатель.
//
// Запускается только в docker-compose.e2e.yml и никогда в проде.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	addr := env("STUB_ADDR", ":8099")
	// Адрес стаба для браузера: на него ведут ссылки на оплату.
	public := strings.TrimRight(env("STUB_PUBLIC_URL", "https://stub.local"), "/")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	registerYooKassa(mux, public)
	registerPlatega(mux, public)
	registerTelegram(mux)
	registerMail(mux)

	log.Printf("[stub] слушает %s", addr)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("[stub] %v", err)
	}
}

func env(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
