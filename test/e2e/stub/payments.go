package main

import (
	"bytes"
	"encoding/json"
	"html/template"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// YooKassa
//
//	POST /payments       — создание платежа (Idempotence-Key повторяет ответ)
//	GET  /payments/{id}  — состояние платежа
//	POST /refunds        — возврат
//
// Служебные адреса:
//
//	POST /stub/yookassa/status/{id}?status=succeeded[&amount=1.00][&currency=USD]
//	POST /stub/yookassa/mode?key=<telegram_id>&mode=ok|error|drop — ответы на
//	создание платежа для этого покупателя
// ---------------------------------------------------------------------------

type amount struct {
	Value    string `json:"value"`
	Currency string `json:"currency"`
}

type yooPayment struct {
	ID            string         `json:"id"`
	Status        string         `json:"status"`
	Paid          bool           `json:"paid"`
	Amount        amount         `json:"amount"`
	Confirmation  map[string]any `json:"confirmation,omitempty"`
	PaymentMethod map[string]any `json:"payment_method,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	CreatedAt     string         `json:"created_at"`

	returnURL string
}

type yooStub struct {
	mu   sync.Mutex
	data map[string]*yooPayment
	keys map[string]string // Idempotence-Key → платёж
	modes
}

func registerYooKassa(mux *http.ServeMux, public string) {
	st := &yooStub{data: map[string]*yooPayment{}, keys: map[string]string{}, modes: modes{}}

	mux.HandleFunc("POST /payments", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Amount       amount         `json:"amount"`
			Metadata     map[string]any `json:"metadata"`
			Confirmation struct {
				ReturnURL string `json:"return_url"`
			} `json:"confirmation"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Amount.Value == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"type": "error", "code": "invalid_request"})
			return
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		buyer, _ := req.Metadata["telegram_id"].(string)
		if st.modes[buyer] == "error" {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"type": "error", "code": "internal_server_error"})
			return
		}
		key := r.Header.Get("Idempotence-Key")
		p := st.data[st.keys[key]]
		if key == "" || p == nil {
			id := uuid.NewString()
			p = &yooPayment{
				ID: id, Status: "pending", Amount: req.Amount, Metadata: req.Metadata,
				Confirmation: map[string]any{"type": "redirect", "confirmation_url": public + "/pay/yookassa/" + id},
				CreatedAt:    time.Now().UTC().Format(time.RFC3339),
				returnURL:    req.Confirmation.ReturnURL,
			}
			st.data[id], st.keys[key] = p, id
			log.Printf("[stub] yookassa: создан платёж %s на %s %s", id, p.Amount.Value, p.Amount.Currency)
		}
		if st.modes[buyer] == "drop" {
			dropConnection(w) // платёж создан, а ответ потерян
			return
		}
		writeJSON(w, http.StatusOK, p)
	})

	mux.HandleFunc("GET /payments/{id}", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		p := st.data[r.PathValue("id")]
		if p == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"type": "error", "code": "not_found"})
			return
		}
		writeJSON(w, http.StatusOK, p)
	})

	// Возвраты в E2E не проверяем — отвечаем успехом, чтобы не ломать поток.
	mux.HandleFunc("POST /refunds", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"id": uuid.NewString(), "status": "succeeded"})
	})

	set := func(id, status, value, currency string) *yooPayment {
		st.mu.Lock()
		defer st.mu.Unlock()
		p := st.data[id]
		if p == nil {
			return nil
		}
		p.Status = status
		p.Paid = status == "succeeded" || status == "waiting_for_capture"
		if value != "" {
			p.Amount.Value = value
		}
		if currency != "" {
			p.Amount.Currency = currency
		}
		if p.Paid {
			p.PaymentMethod = map[string]any{"id": uuid.NewString(), "type": "bank_card", "saved": false}
		}
		log.Printf("[stub] yookassa: платёж %s → %s", id, status)
		return p
	}
	mux.HandleFunc("POST /stub/yookassa/status/{id}", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if set(r.PathValue("id"), q.Get("status"), q.Get("amount"), q.Get("currency")) == nil {
			http.Error(w, "unknown payment", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /stub/yookassa/mode", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.set(r)
		w.WriteHeader(http.StatusNoContent)
	})

	webhook := os.Getenv("STUB_YOOKASSA_WEBHOOK_URL")
	registerPayPage(mux, "yookassa", func(id string) (payPage, bool) {
		st.mu.Lock()
		defer st.mu.Unlock()
		p := st.data[id]
		if p == nil {
			return payPage{}, false
		}
		return payPage{Provider: "ЮKassa", Amount: p.Amount.Value + " " + p.Amount.Currency, Back: p.returnURL, Fail: p.returnURL}, true
	}, func(id string, paid bool) {
		status := "canceled"
		if paid {
			status = "succeeded"
		}
		set(id, status, "", "")
		body, _ := json.Marshal(map[string]any{
			"type": "notification", "event": "payment." + status, "object": map[string]any{"id": id, "status": status},
		})
		notify(webhook, body, nil)
	})
}

// ---------------------------------------------------------------------------
// Platega (docs.platega.com)
//
//	POST /transaction/process — создание транзакции (статус PENDING)
//	GET  /transaction/{id}    — статус транзакции
//
// Заголовки X-MerchantId / X-Secret сверяются со STUB_PLATEGA_MERCHANT_ID /
// STUB_PLATEGA_SECRET, если они заданы.
//
// Служебные адреса:
//
//	POST /stub/platega/status/{id}?status=CONFIRMED[&amount=1]
//	POST /stub/platega/mode?key=<почта покупателя>&mode=ok|error|drop — ответы
//	на создание транзакции для этого покупателя
// ---------------------------------------------------------------------------

type plategaTx struct {
	ID       string
	Status   string
	Amount   json.Number
	Currency string
	Payload  string
	Return   string
	Failed   string
}

type plategaStub struct {
	mu  sync.Mutex
	txs map[string]*plategaTx
	modes
}

func registerPlatega(mux *http.ServeMux, public string) {
	st := &plategaStub{txs: map[string]*plategaTx{}, modes: modes{}}
	merchant := strings.TrimSpace(os.Getenv("STUB_PLATEGA_MERCHANT_ID"))
	secret := os.Getenv("STUB_PLATEGA_SECRET")
	authOK := func(r *http.Request) bool {
		if merchant == "" && secret == "" {
			return true
		}
		return strings.EqualFold(r.Header.Get("X-MerchantId"), merchant) && r.Header.Get("X-Secret") == secret
	}

	mux.HandleFunc("POST /transaction/process", func(w http.ResponseWriter, r *http.Request) {
		if !authOK(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHORIZED", "message": "auth"})
			return
		}
		var req struct {
			PaymentMethod  int `json:"paymentMethod"`
			PaymentDetails struct {
				Amount   json.Number `json:"amount"`
				Currency string      `json:"currency"`
			} `json:"paymentDetails"`
			Payload   string `json:"payload"`
			Return    string `json:"return"`
			FailedURL string `json:"failedUrl"`
			Metadata  struct {
				UserEmail string `json:"user_email"`
			} `json:"metadata"`
		}
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&req); err != nil || req.PaymentDetails.Amount == "" || req.Metadata.UserEmail == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "VALIDATION", "message": "bad request"})
			return
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		buyer := req.Metadata.UserEmail
		if st.modes[buyer] == "error" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "METHOD_UNAVAILABLE", "message": "stub"})
			return
		}
		tx := &plategaTx{
			ID: uuid.NewString(), Status: "PENDING", Amount: req.PaymentDetails.Amount, Currency: req.PaymentDetails.Currency,
			Payload: req.Payload, Return: req.Return, Failed: req.FailedURL,
		}
		st.txs[tx.ID] = tx
		log.Printf("[stub] platega: создана транзакция %s на %s %s", tx.ID, tx.Amount, tx.Currency)
		if st.modes[buyer] == "drop" {
			dropConnection(w)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"paymentMethod":  "SBPQR",
			"transactionId":  tx.ID,
			"redirect":       public + "/pay/platega/" + tx.ID,
			"paymentDetails": string(tx.Amount) + " " + tx.Currency,
			"status":         "PENDING",
			"expiresIn":      "00:15:00",
			"merchantId":     merchant,
		})
	})

	mux.HandleFunc("GET /transaction/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !authOK(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHORIZED", "message": "auth"})
			return
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		tx := st.txs[r.PathValue("id")]
		if tx == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"code": "NOT_FOUND"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":             tx.ID,
			"status":         tx.Status,
			"paymentDetails": map[string]any{"amount": tx.Amount, "currency": tx.Currency},
			"payload":        tx.Payload,
		})
	})

	set := func(id, status, value string) *plategaTx {
		st.mu.Lock()
		defer st.mu.Unlock()
		tx := st.txs[id]
		if tx == nil {
			return nil
		}
		tx.Status = status
		if value != "" {
			tx.Amount = json.Number(value)
		}
		log.Printf("[stub] platega: транзакция %s → %s", id, status)
		cp := *tx
		return &cp
	}
	mux.HandleFunc("POST /stub/platega/status/{id}", func(w http.ResponseWriter, r *http.Request) {
		if set(r.PathValue("id"), strings.ToUpper(r.URL.Query().Get("status")), r.URL.Query().Get("amount")) == nil {
			http.Error(w, "unknown transaction", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /stub/platega/mode", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.set(r)
		w.WriteHeader(http.StatusNoContent)
	})

	callback := os.Getenv("STUB_PLATEGA_CALLBACK_URL")
	registerPayPage(mux, "platega", func(id string) (payPage, bool) {
		st.mu.Lock()
		defer st.mu.Unlock()
		tx := st.txs[id]
		if tx == nil {
			return payPage{}, false
		}
		return payPage{Provider: "Platega", Amount: string(tx.Amount) + " " + tx.Currency, Back: tx.Return, Fail: tx.Failed}, true
	}, func(id string, paid bool) {
		status := "CANCELED"
		if paid {
			status = "CONFIRMED"
		}
		tx := set(id, status, "")
		if tx == nil {
			return
		}
		body, _ := json.Marshal(map[string]any{
			"id": tx.ID, "amount": tx.Amount, "currency": tx.Currency, "status": status, "paymentMethod": 2, "payload": tx.Payload,
		})
		notify(callback, body, map[string]string{"X-MerchantId": merchant, "X-Secret": secret})
	})
}

// ---------------------------------------------------------------------------
// Страница оплаты: на неё ведёт ссылка из бота или с сайта.
// ---------------------------------------------------------------------------

type payPage struct {
	Provider, Amount, Back, Fail string
}

var payPageHTML = template.Must(template.New("pay").Parse(`<!doctype html>
<html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Стенд: {{.Provider}}</title>
<body style="font:18px/1.5 system-ui;max-width:28rem;margin:3rem auto;padding:0 1rem">
<h1>{{.Provider}}, тестовая оплата</h1>
<p>Сумма: {{.Amount}}. Деньги не списываются.</p>
<form method="post">
<button name="result" value="paid">Оплатить</button>
<button name="result" value="canceled">Отказаться</button>
<button name="result" value="back">Вернуться без оплаты</button>
</form></body></html>`))

func registerPayPage(mux *http.ServeMux, name string, find func(id string) (payPage, bool), finish func(id string, paid bool)) {
	mux.HandleFunc("GET /pay/"+name+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		page, ok := find(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = payPageHTML.Execute(w, page)
	})
	mux.HandleFunc("POST /pay/"+name+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		page, ok := find(id)
		if !ok {
			http.NotFound(w, r)
			return
		}
		to := page.Back
		switch r.FormValue("result") {
		case "paid":
			finish(id, true)
		case "canceled":
			finish(id, false)
			to = page.Fail
		}
		http.Redirect(w, r, to, http.StatusSeeOther)
	})
}

// modes — как отвечать покупателю: у каждого теста свой, чтобы тесты шли
// одновременно.
type modes map[string]string

func (m modes) set(r *http.Request) { m[r.URL.Query().Get("key")] = r.URL.Query().Get("mode") }

// notify отправляет уведомление провайдера в billing.
func notify(url string, body []byte, headers map[string]string) {
	if url == "" {
		return
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Printf("[stub] уведомление: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("[stub] уведомление: %v", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	log.Printf("[stub] уведомление принято: %d", resp.StatusCode)
}

// dropConnection обрывает соединение без ответа.
func dropConnection(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			_ = conn.Close()
		}
	}
}
