package tg_bot_gateway

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"vpn-platform/internal/clients"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/webauth"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

type inlineButton struct {
	Text string `json:"text"`
	URL  string `json:"url"`
	Data string `json:"callback_data"`
}

func inlineButtons(t *testing.T, r sentRequest) []inlineButton {
	t.Helper()
	var kb struct {
		Rows [][]inlineButton `json:"inline_keyboard"`
	}
	if err := json.Unmarshal([]byte(r.Params["reply_markup"]), &kb); err != nil {
		t.Fatalf("reply_markup %q: %v", r.Params["reply_markup"], err)
	}
	var out []inlineButton
	for _, row := range kb.Rows {
		out = append(out, row...)
	}
	return out
}

func press(app *App, data string) {
	app.handleCallbackQuery(context.Background(), &tgbotapi.CallbackQuery{
		ID: "cb", From: &tgbotapi.User{ID: testChat}, Data: data,
		Message: &tgbotapi.Message{MessageID: 7, Chat: &tgbotapi.Chat{ID: testChat, Type: "private"}},
	})
}

func (ft *fakeTelegram) lastEdit(t *testing.T) sentRequest {
	t.Helper()
	e := ft.sent("editMessageText")
	if len(e) == 0 {
		t.Fatal("no edits")
	}
	return e[len(e)-1]
}

func testSite(t *testing.T) *siteConfig {
	t.Helper()
	keys, err := webauth.NewKeys(strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	return &siteConfig{publicURL: "https://house.example", keys: keys}
}

// Устройство → приложение → «Подключить»: два нажатия до установки, третье
// открывает приложение через страницу сайта.
func TestConnectFlowOnEveryPlatform(t *testing.T) {
	for _, p := range clients.Platforms {
		t.Run(string(p.ID), func(t *testing.T) {
			app, ft, _ := newTestApp(t)
			app.site = testSite(t)
			send(app, btnConnect)
			var devices []string
			for _, b := range inlineButtons(t, ft.last(t)) {
				devices = append(devices, b.Data)
			}
			if !contains(devices, "c:d:"+string(p.ID)) {
				t.Fatalf("devices %v", devices)
			}

			press(app, "c:d:"+string(p.ID))
			card := ft.lastEdit(t)
			offer := clients.Offers(p.ID)[0]
			if !offer.Recommended {
				t.Fatal("the first offer must be the recommended one")
			}
			var install, connect string
			for _, b := range inlineButtons(t, card) {
				switch {
				case b.URL == offer.InstallURL:
					install = b.URL
				case strings.HasPrefix(b.URL, "https://house.example/connect#t="):
					connect = b.URL
				}
			}
			if install == "" || connect == "" {
				t.Fatalf("card buttons %+v", inlineButtons(t, card))
			}
			ticket, err := app.site.keys.Open(strings.TrimPrefix(connect, "https://house.example/connect#t="), time.Now())
			if err != nil || ticket.AccountID != testChat || ticket.Client != offer.App {
				t.Fatalf("ticket %+v %v", ticket, err)
			}
			if strings.Contains(connect, "5512345678") {
				t.Fatal("the button reveals the account number")
			}

			// Остальные приложения и ручной импорт достижимы кнопками.
			press(app, "c:o:"+string(p.ID))
			others := inlineButtons(t, ft.lastEdit(t))
			for _, o := range clients.Offers(p.ID) {
				found := false
				for _, b := range others {
					found = found || b.Data == "c:a:"+string(p.ID)+":"+o.App
				}
				if !found {
					t.Errorf("no button for %s", o.App)
				}
			}
		})
	}
}

// Каждая кнопка каждого экрана что-то делает, а подписи и данные укладываются
// в ограничения Telegram.
func TestEveryConnectButtonWorks(t *testing.T) {
	app, ft, _ := newTestApp(t)
	app.site = testSite(t)
	seen := map[string]bool{}
	queue := []string{cbConnect}
	for len(queue) > 0 {
		data := queue[0]
		queue = queue[1:]
		if seen[data] {
			continue
		}
		seen[data] = true
		press(app, data)
		answers := ft.sent("answerCallbackQuery")
		if a := answers[len(answers)-1]; a.Params["text"] == staleCallbackText {
			t.Errorf("button %q is not handled", data)
		}
		if strings.HasPrefix(data, "c:l:") || strings.HasPrefix(data, cbAction) {
			continue
		}
		edit := ft.lastEdit(t)
		if text := edit.Params["text"]; len([]rune(text)) > 4096 || strings.Count(text, "*")%2 != 0 || strings.Count(text, "_")%2 != 0 {
			t.Errorf("%s: text does not fit Telegram: %d runes", data, len([]rune(text)))
		}
		for _, b := range inlineButtons(t, edit) {
			if len(b.Data) > 64 || (b.Data == "" && !strings.HasPrefix(b.URL, "https://")) {
				t.Errorf("%s: button %+v", data, b)
			}
			if b.Data != "" {
				queue = append(queue, b.Data)
			}
		}
	}
	for _, want := range []string{"c:r", "c:a:ios:happ", "c:a:ios:incy", "c:l:streisand", "c:l:v2rage"} {
		if !seen[want] {
			t.Errorf("%s is unreachable", want)
		}
	}
}

func TestConnectWithoutAccessOffersTrialOrPlan(t *testing.T) {
	o := clients.Offers(clients.IOS)[0]
	datas := func(s screen) string {
		var out []string
		for _, row := range s.rows {
			for _, b := range row {
				if b.CallbackData != nil {
					out = append(out, *b.CallbackData)
				} else {
					out = append(out, "url")
				}
			}
		}
		return strings.Join(out, " ")
	}
	if got := datas(connectAppScreen(clients.IOS, o, accessState{}, "https://x")); got != "url a:trial a:buy c:o:ios c" {
		t.Errorf("new user: %s", got)
	}
	if got := datas(connectAppScreen(clients.IOS, o, accessState{TrialUsed: true}, "https://x")); got != "url a:buy c:o:ios c" {
		t.Errorf("trial used: %s", got)
	}
	// Сайт не настроен: «Подключить» присылает ссылку и шаги в чат.
	if got := datas(connectAppScreen(clients.IOS, o, accessState{Active: true}, "")); got != "url c:l:v2rage c:o:ios c" {
		t.Errorf("without the site: %s", got)
	}
}

// Ссылка для ручного импорта запрашивается под выбранное приложение; кнопки
// старых клавиатур дают то же, что раньше.
func TestLinkRequests(t *testing.T) {
	for button, group := range map[string]any{
		btnGetConfig: nil, btnClientHapp: "happ", btnClientXray: "xray",
	} {
		app, _, pub := newTestApp(t)
		send(app, button)
		if pub.count() != 1 || pub.msgs[0].Raw["client_group"] != group || pub.msgs[0].Key != "5512345678" {
			t.Errorf("%s: %+v", button, pub.msgs)
		}
	}
	app, _, pub := newTestApp(t)
	press(app, "c:l:incy")
	if pub.count() != 1 || pub.msgs[0].Raw["client_group"] != "incy" {
		t.Fatalf("manual import: %+v", pub.msgs)
	}
	press(app, "c:l:unknown")
	if pub.count() != 1 {
		t.Fatal("unknown application accepted")
	}
}

// После оплаты приходит меню подписки, а шаг ещё «выбор способа оплаты»:
// пункты меню всё равно работают.
func TestMenuWorksAfterPaymentStep(t *testing.T) {
	app, _, pub := newTestApp(t)
	send(app, btnBuySubscription)
	send(app, labelMonthly())
	send(app, btnPayMethodPlatega)
	send(app, btnGetConfig)
	if n := pub.count(); n != 2 || pub.msgs[1].Raw["type"] != string(kafkacontracts.SubscriptionCommandGetLinks) {
		t.Fatalf("commands %+v", pub.msgs)
	}
}

func TestCallbackFromAnotherChatIsRejected(t *testing.T) {
	app, ft, pub := newTestApp(t)
	for name, cq := range map[string]*tgbotapi.CallbackQuery{
		"group":        {ID: "1", From: &tgbotapi.User{ID: 5}, Data: "c:l:happ", Message: &tgbotapi.Message{Chat: &tgbotapi.Chat{ID: -100, Type: "supergroup"}}},
		"foreign chat": {ID: "2", From: &tgbotapi.User{ID: 5}, Data: "a:trial", Message: &tgbotapi.Message{Chat: &tgbotapi.Chat{ID: 6, Type: "private"}}},
		"no message":   {ID: "3", From: &tgbotapi.User{ID: 5}, Data: "a:trial"},
		"unknown":      {ID: "4", From: &tgbotapi.User{ID: 5}, Data: "pay:1", Message: &tgbotapi.Message{Chat: &tgbotapi.Chat{ID: 5, Type: "private"}}},
	} {
		app.handleCallbackQuery(context.Background(), cq)
		answers := ft.sent("answerCallbackQuery")
		if a := answers[len(answers)-1]; a.Params["text"] != staleCallbackText {
			t.Errorf("%s: %v", name, a.Params)
		}
	}
	if pub.count() != 0 {
		t.Fatalf("commands %v", pub.msgs)
	}
}

// Сообщения других сервисов: кнопки действий и отсутствие лишних данных в логе.
func TestNotificationButtons(t *testing.T) {
	app, ft, _ := newTestApp(t)
	if err := app.sendKafkaNotificationToUser(context.Background(), &kafkacontracts.TgNotification{
		TelegramID: testChat, Message: "x",
		Buttons: []kafkacontracts.TgInlineButton{{Text: "A", Action: kafkacontracts.TgActionConnect}, {Text: "B", Action: kafkacontracts.TgActionSupport}},
	}); err != nil {
		t.Fatal(err)
	}
	b := inlineButtons(t, ft.last(t))
	if len(b) != 2 || b[0].Data != "a:connect" || b[1].Data != "a:support" {
		t.Fatalf("buttons %+v", b)
	}
	press(app, b[0].Data)
	if !strings.Contains(ft.last(t).Params["text"], "На каком устройстве") {
		t.Fatalf("connect action: %s", ft.last(t).Params["text"])
	}
	t.Setenv("SUPPORT_TELEGRAM", "@help_desk")
	press(app, b[1].Data)
	if s := inlineButtons(t, ft.last(t)); s[0].URL != "https://t.me/help_desk" {
		t.Fatalf("support buttons %+v", s)
	}
}

func TestLogTextHidesPersonalMessages(t *testing.T) {
	for in, want := range map[string]string{
		"/start":                             "/start",
		"/start ref_abc":                     "/start ref_abc",
		"/start w" + strings.Repeat("A", 43): "/start <site request>",
		btnConnect:                           btnConnect,
		btnDownloadVPN:                       btnDownloadVPN,
		"https://race-src.com/sub/personal-token": "<free text>",
		"123456": "<free text>",
		"":       "",
	} {
		if got := logText(in); got != want {
			t.Errorf("%q → %q, want %q", in, got, want)
		}
	}
}

func TestSiteCodeText(t *testing.T) {
	op := func(p webauth.Purpose, hint, username, email string) string {
		ch := &webauth.Challenge{Purpose: p, UsernameHint: hint, ClientLabel: "Chrome, Windows"}
		ch.Telegram.Username = username
		return siteCodeText(&webauth.Opened{Challenge: ch, Code: "012345", AccountEmail: email})
	}
	login := op(webauth.PurposeLogin, "old_name", "new_name", "")
	for _, want := range []string{"Вход на сайт", "<code>012345</code>", "Chrome, Windows", "@old_name", "@new_name", "Никому"} {
		if !strings.Contains(login, want) {
			t.Errorf("login text lacks %q", want)
		}
	}
	link := op(webauth.PurposeLink, "", "u", "ivan.petrov@example.com")
	if !strings.Contains(link, "Привязка") || !strings.Contains(link, "i***v@example.com") || strings.Contains(link, "ivan.petrov") {
		t.Errorf("link text: %s", link)
	}
	if s := op(webauth.PurposeLogin, "Same", "same", ""); strings.Contains(s, "На сайте указано") {
		t.Error("letter case is not a mismatch")
	}
	if s := op(webauth.PurposeLogin, "name", "", ""); !strings.Contains(s, "имени нет") {
		t.Error("a missing username is not explained")
	}
}

func TestClassifySend(t *testing.T) {
	for _, c := range []struct {
		err    error
		want   sendOutcome
		reason string
	}{
		{nil, sendOK, ""},
		{&tgbotapi.Error{Code: 403, Message: "Forbidden: bot was blocked by the user"}, sendRejected, "telegram_403"},
		{&tgbotapi.Error{Code: 400, Message: "Bad Request: chat not found"}, sendRejected, "telegram_400"},
		{&tgbotapi.Error{Code: 429, ResponseParameters: tgbotapi.ResponseParameters{RetryAfter: 7}}, sendNotAccepted, "rate_limited"},
		{&tgbotapi.Error{Code: 502, Message: "Bad Gateway"}, sendUncertain, "telegram_502"},
		{context.DeadlineExceeded, sendUncertain, "no_response"},
	} {
		got, reason, _ := classifySend(c.err)
		if got != c.want || reason != c.reason {
			t.Errorf("%v: %v %s", c.err, got, reason)
		}
	}
	// Настоящий отказ соединения.
	app, ft, _ := newTestApp(t)
	ft.srv.Close()
	_, err := app.bot.Send(tgbotapi.NewMessage(1, "x"))
	if got, reason, _ := classifySend(err); got != sendNotAccepted || reason != "no_connection" {
		t.Errorf("closed port: %v %s (%v)", got, reason, err)
	}
}
