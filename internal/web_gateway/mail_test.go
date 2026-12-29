package web_gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/webauth"
)

func TestSMTPBZRequest(t *testing.T) {
	status := http.StatusOK
	var form map[string][]string
	var auth, path, method string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Errorf("not multipart: %v", err)
		}
		form, auth, path, method = r.MultipartForm.Value, r.Header.Get("Authorization"), r.URL.Path, r.Method
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"result":true,"to":"user@example.com"}`)
	}))
	defer srv.Close()
	cfg := MailConfig{APIBase: srv.URL + "/v1/", APIKey: "key-123", From: "no-reply@example.com"}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	m := newSMTPBZ(cfg)
	l := letter{To: "user@example.com", Subject: "Тема", HTML: "<b>1</b>", Text: "1"}
	if err := m.Send(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if method != http.MethodPost || path != "/v1/smtp/send" || auth != "key-123" {
		t.Fatalf("%s %s %q", method, path, auth)
	}
	for k, want := range map[string]string{"from": "no-reply@example.com", "name": "House VPN", "to": "user@example.com", "subject": "Тема", "html": "<b>1</b>", "text": "1"} {
		if got := form[k]; len(got) != 1 || got[0] != want {
			t.Errorf("%s = %v", k, got)
		}
	}
	for _, code := range []int{400, 401, 500, 302} {
		status = code
		err := m.Send(context.Background(), l)
		if err == nil {
			t.Errorf("http %d is treated as sent", code)
		} else if strings.Contains(err.Error(), "user@example.com") || strings.Contains(err.Error(), "key-123") {
			t.Errorf("the error reveals data: %v", err)
		}
	}
	srv.Close()
	if err := m.Send(context.Background(), l); err == nil || strings.Contains(err.Error(), "key-123") {
		t.Errorf("closed server: %v", err)
	}
}

func TestCodeLetter(t *testing.T) {
	to, err := accounts.ParseEmail("user@example.com")
	if err != nil {
		t.Fatal(err)
	}
	subjects := map[string]bool{}
	for _, p := range []webauth.Purpose{webauth.PurposeLogin, webauth.PurposeLink, webauth.PurposeReauth} {
		l, err := codeLetter(to, p, "012345", "Chrome, Windows", "https://house.example")
		if err != nil {
			t.Fatal(err)
		}
		subjects[l.Subject] = true
		if strings.Contains(l.Subject, "012345") {
			t.Error("the code is in the subject")
		}
		for _, body := range []string{l.HTML, l.Text} {
			for _, want := range []string{"012345", "10 минут", "Chrome, Windows", "Никому", "https://house.example"} {
				if !strings.Contains(body, want) {
					t.Errorf("%s: no %q", p, want)
				}
			}
		}
		// Единственная картинка — логотип сайта, без признаков получателя.
		if strings.Count(l.HTML, "<img") != 1 || !strings.Contains(l.HTML, `<img src="https://house.example/logo-mail.png" width="40"`) ||
			strings.Contains(l.HTML, "http://") {
			t.Error("the letter loads something besides the site logo")
		}
	}
	if len(subjects) != 3 {
		t.Errorf("subjects do not tell login from linking: %v", subjects)
	}
}

func TestLoadConfigReportsEveryProblem(t *testing.T) {
	good := map[string]string{
		"WEB_PUBLIC_URL": "https://house.example/", "HOUSE_WEB_SECRET": strings.Repeat("ab", 32), "WEB_BOT_USERNAME": "@test_bot",
		"SUBSCRIPTION_PUBLIC_BASE_URL": "https://sub.example/sub/", "SUPPORT_EMAIL": "help@example.com", "SUPPORT_TELEGRAM": "@help_desk", "TRIAL_DAYS": "7",
		"MAIL_API_KEY": "k", "MAIL_FROM": "no-reply@example.com", "MAIL_API_BASE": "", "MAIL_FROM_NAME": "",
	}
	for k, v := range good {
		t.Setenv(k, v)
	}
	cfg, err := LoadConfig()
	if err != nil || cfg.PublicURL != "https://house.example" || cfg.BotUsername != "test_bot" || cfg.Mail.APIBase != defaultMailAPI {
		t.Fatalf("%+v %v", cfg, err)
	}
	for k, bad := range map[string]string{
		"WEB_PUBLIC_URL": "http://house.example", "HOUSE_WEB_SECRET": "short", "WEB_BOT_USERNAME": "",
		"SUBSCRIPTION_PUBLIC_BASE_URL": "https://sub.example/sub", "MAIL_API_KEY": "", "MAIL_FROM": "no-reply", "TRIAL_DAYS": "3", "SUPPORT_TELEGRAM": "", "SUPPORT_EMAIL": "x",
	} {
		t.Setenv(k, bad)
		_, err := LoadConfig()
		if err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("%s=%q: %v", k, bad, err)
		}
		if bad != "" && err != nil && k == "HOUSE_WEB_SECRET" && strings.Contains(err.Error(), "short") {
			t.Error("the error prints the secret")
		}
		t.Setenv(k, good[k])
	}
}

func TestClientLabel(t *testing.T) {
	for ua, want := range map[string]string{
		"Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1": "Safari, iPhone",
		"Mozilla/5.0 (Linux; Android 15) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0 Mobile Safari/537.36":                                "Chrome, Android",
		"Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0 YaBrowser/25.0 Safari/537.36":                          "Яндекс Браузер, Windows",
		"<script>alert(1)</script>": "неизвестный браузер",
		"":                          "неизвестный браузер",
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("User-Agent", ua)
		if got := clientLabel(r); got != want {
			t.Errorf("%q: %q, want %q", ua, got, want)
		}
	}
}

func TestDisposableDomains(t *testing.T) {
	for d, want := range map[string]bool{"mailinator.com": true, "a.b.mailinator.com": true, "gmail.com": false, "notmailinator.com": false, "com": false, "": false} {
		if got := isDisposable(d); got != want {
			t.Errorf("%q: %v", d, got)
		}
	}
}
