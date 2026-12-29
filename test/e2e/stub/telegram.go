package main

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// Telegram Bot API: методы, которыми пользуется бот. Неизвестный метод отвечает
// {"ok":true,"result":true}.
//
// Служебные адреса:
//
//	POST /stub/telegram/update             — новое событие (тело без update_id)
//	GET  /stub/telegram/messages?chat_id=N — всё, что бот отправил в чат
//	POST /stub/telegram/mode?chat_id=N&mode=ok|blocked|drop — ответы чата
//	POST /stub/telegram/user?chat_id=N&username=имя — сменить имя в Telegram.
//	Бот узнаёт о смене из следующего сообщения или спросив сам (getChat);
//	пустое — имени нет
//	GET  /stub/telegram/rejected           — сообщения, которые Telegram не
//	принял бы: ошибки разметки, длины и кнопок (markup.go)
// ---------------------------------------------------------------------------

type tgCall struct {
	Method string            `json:"method"`
	At     time.Time         `json:"at"`
	ID     int               `json:"message_id"`
	Params map[string]string `json:"params"`
}

type tgStub struct {
	mu      sync.Mutex
	updates []json.RawMessage
	nextUpd int
	nextMsg int
	calls   map[string][]tgCall // chat_id → отправленное
	modes   map[string]string
	names   map[string]string // chat_id → нынешнее имя
	arrived chan struct{}
	// rejected — сообщения с ошибками: настоящий Telegram их не доставит.
	rejected []tgRejected
}

type tgRejected struct {
	Method string `json:"method"`
	ChatID string `json:"chat_id"`
	Reason string `json:"reason"`
	Text   string `json:"text"`
}

func registerTelegram(mux *http.ServeMux) {
	st := &tgStub{
		nextUpd: int(time.Now().Unix()), nextMsg: 1000, calls: map[string][]tgCall{}, modes: map[string]string{},
		names: map[string]string{}, arrived: make(chan struct{}, 1),
	}
	username := env("STUB_BOT_USERNAME", "house_e2e_bot")

	mux.HandleFunc("/{bot}/{method}", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.PathValue("bot"), "bot") {
			http.NotFound(w, r)
			return
		}
		_ = r.ParseMultipartForm(8 << 20)
		_ = r.ParseForm()
		method := r.PathValue("method")
		switch method {
		case "getMe":
			tgOK(w, map[string]any{"id": 1, "is_bot": true, "first_name": "House", "username": username})
		case "getUpdates":
			tgOK(w, st.poll(r))
		case "getChat":
			st.getChat(w, r.FormValue("chat_id"))
		default:
			st.record(w, r, method)
		}
	})

	mux.HandleFunc("POST /stub/telegram/update", func(w http.ResponseWriter, r *http.Request) {
		var upd map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&upd); err != nil {
			http.Error(w, "bad update", http.StatusBadRequest)
			return
		}
		st.mu.Lock()
		upd["update_id"] = json.RawMessage(strconv.Itoa(st.nextUpd))
		st.nextUpd++
		st.rememberSender(upd)
		raw, _ := json.Marshal(upd)
		st.updates = append(st.updates, raw)
		st.mu.Unlock()
		select {
		case st.arrived <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /stub/telegram/user", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.names[r.URL.Query().Get("chat_id")] = r.URL.Query().Get("username")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /stub/telegram/messages", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		out := st.calls[r.URL.Query().Get("chat_id")]
		if out == nil {
			out = []tgCall{}
		}
		writeJSON(w, http.StatusOK, out)
	})
	mux.HandleFunc("GET /stub/telegram/rejected", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		out := st.rejected
		if out == nil {
			out = []tgRejected{}
		}
		writeJSON(w, http.StatusOK, out)
	})
	mux.HandleFunc("POST /stub/telegram/mode", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.modes[r.URL.Query().Get("chat_id")] = r.URL.Query().Get("mode")
		w.WriteHeader(http.StatusNoContent)
	})
}

// rememberSender запоминает имя того, кто написал боту или нажал кнопку.
func (st *tgStub) rememberSender(upd map[string]json.RawMessage) {
	for _, kind := range []string{"message", "callback_query"} {
		var body struct {
			From struct {
				ID       int64  `json:"id"`
				Username string `json:"username"`
			} `json:"from"`
		}
		if raw, ok := upd[kind]; ok && json.Unmarshal(raw, &body) == nil && body.From.ID != 0 {
			st.names[strconv.FormatInt(body.From.ID, 10)] = body.From.Username
		}
	}
}

// getChat отвечает только про тех, кто боту знаком, — как и Telegram.
func (st *tgStub) getChat(w http.ResponseWriter, chat string) {
	st.mu.Lock()
	username, known := st.names[chat]
	st.mu.Unlock()
	if !known {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error_code": 400, "description": "Bad Request: chat not found"})
		return
	}
	id, _ := strconv.ParseInt(chat, 10, 64)
	result := map[string]any{"id": id, "type": "private", "first_name": "Анна"}
	if username != "" {
		result["username"] = username
	}
	tgOK(w, result)
}

// poll — getUpdates с ожиданием: возвращает события начиная с offset.
func (st *tgStub) poll(r *http.Request) []json.RawMessage {
	offset, _ := strconv.Atoi(r.FormValue("offset"))
	deadline := time.After(20 * time.Second)
	for {
		st.mu.Lock()
		out := []json.RawMessage{}
		for _, raw := range st.updates {
			var u struct {
				ID int `json:"update_id"`
			}
			if json.Unmarshal(raw, &u) == nil && u.ID >= offset {
				out = append(out, raw)
			}
		}
		st.mu.Unlock()
		if len(out) > 0 {
			return out
		}
		select {
		case <-st.arrived:
		case <-r.Context().Done():
			return out
		case <-deadline:
			return out
		}
	}
}

func (st *tgStub) record(w http.ResponseWriter, r *http.Request, method string) {
	params := map[string]string{}
	for k, v := range r.Form {
		params[k] = strings.Join(v, ",")
	}
	chat := params["chat_id"]
	if err := checkMessage(method, params); err != nil {
		st.mu.Lock()
		st.rejected = append(st.rejected, tgRejected{method, chat, err.Error(), params["text"]})
		st.mu.Unlock()
		log.Printf("[stub] telegram: %s отклонён: %v", method, err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error_code": 400, "description": "Bad Request: " + err.Error()})
		return
	}
	st.mu.Lock()
	id := st.nextMsg
	if method == "editMessageText" || method == "editMessageReplyMarkup" || method == "deleteMessage" {
		id, _ = strconv.Atoi(params["message_id"])
	} else {
		st.nextMsg++
	}
	mode := st.modes[chat]
	if mode != "blocked" {
		st.calls[chat] = append(st.calls[chat], tgCall{Method: method, At: time.Now().UTC(), ID: id, Params: params})
	}
	st.mu.Unlock()

	switch {
	case mode == "blocked" && chat != "":
		writeJSON(w, http.StatusForbidden, map[string]any{
			"ok": false, "error_code": 403, "description": "Forbidden: bot was blocked by the user",
		})
	case mode == "drop" && chat != "":
		dropConnection(w) // сообщение принято, а ответ потерян
	case strings.HasPrefix(method, "send") || strings.HasPrefix(method, "edit"):
		chatID, _ := strconv.ParseInt(chat, 10, 64)
		tgOK(w, map[string]any{
			"message_id": id, "date": time.Now().Unix(), "text": params["text"],
			"chat": map[string]any{"id": chatID, "type": "private"},
		})
	default:
		tgOK(w, true)
	}
}

func tgOK(w http.ResponseWriter, result any) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
}
