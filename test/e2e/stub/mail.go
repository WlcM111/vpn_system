package main

import (
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// smtp.bz (docs.smtp.bz): POST /v1/smtp/send, multipart/form-data, ключ в
// заголовке Authorization. Письма никуда не уходят, их читает тест.
//
//	GET  /stub/mail?to=адрес                      — письма на адрес
//	POST /stub/mail/mode?to=адрес&mode=ok|error   — ответы на отправку
// ---------------------------------------------------------------------------

type letter struct {
	At      time.Time `json:"at"`
	From    string    `json:"from"`
	Name    string    `json:"name"`
	To      string    `json:"to"`
	Subject string    `json:"subject"`
	HTML    string    `json:"html"`
	Text    string    `json:"text"`
}

func registerMail(mux *http.ServeMux) {
	var (
		mu      sync.Mutex
		letters []letter
		modes   = map[string]string{}
	)
	key := os.Getenv("STUB_MAIL_API_KEY")

	mux.HandleFunc("POST /v1/smtp/send", func(w http.ResponseWriter, r *http.Request) {
		if key != "" && r.Header.Get("Authorization") != key {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"result": false, "errors": "Unauthorized"})
			return
		}
		if err := r.ParseMultipartForm(4 << 20); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"result": false, "errors": "form"})
			return
		}
		l := letter{
			At: time.Now().UTC(), From: r.FormValue("from"), Name: r.FormValue("name"), To: r.FormValue("to"),
			Subject: r.FormValue("subject"), HTML: r.FormValue("html"), Text: r.FormValue("text"),
		}
		mu.Lock()
		defer mu.Unlock()
		if l.From == "" || l.To == "" || l.Subject == "" || l.HTML == "" || modes[strings.ToLower(l.To)] == "error" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"result": false, "errors": "arguments"})
			return
		}
		letters = append(letters, l)
		writeJSON(w, http.StatusOK, map[string]any{"result": true})
	})
	mux.HandleFunc("GET /stub/mail", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		out := []letter{}
		for _, l := range letters {
			if strings.EqualFold(l.To, r.URL.Query().Get("to")) {
				out = append(out, l)
			}
		}
		writeJSON(w, http.StatusOK, out)
	})
	mux.HandleFunc("POST /stub/mail/mode", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		modes[strings.ToLower(r.URL.Query().Get("to"))] = r.URL.Query().Get("mode")
		w.WriteHeader(http.StatusNoContent)
	})
}
