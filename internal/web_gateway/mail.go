package web_gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/webauth"
)

// MailConfig — доставка писем через HTTP API smtp.bz.
type MailConfig struct {
	APIBase  string
	APIKey   string
	From     string
	FromName string
}

const defaultMailAPI = "https://api.smtp.bz/v1"

func (c *MailConfig) validate() error {
	var errs []error
	if c.APIBase == "" {
		c.APIBase = defaultMailAPI
	}
	c.APIBase = strings.TrimRight(c.APIBase, "/")
	if u, err := url.Parse(c.APIBase); err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		errs = append(errs, errors.New("MAIL_API_BASE must be a URL"))
	}
	if c.APIKey == "" {
		errs = append(errs, errors.New("MAIL_API_KEY is required: the site sends sign-in codes by email"))
	}
	if _, err := accounts.ParseEmail(c.From); err != nil {
		errs = append(errs, errors.New("MAIL_FROM must be an address on the domain verified in smtp.bz"))
	}
	if c.FromName == "" {
		c.FromName = "House VPN"
	}
	return errors.Join(errs...)
}

// letter — готовое письмо.
type letter struct {
	To, Subject, HTML, Text string
}

// mailSender отправляет письмо.
type mailSender interface {
	Send(ctx context.Context, l letter) error
}

// smtpBZ — отправка через POST {base}/smtp/send: multipart/form-data, ключ в
// заголовке Authorization без префикса (https://docs.smtp.bz/#/api, 28.12.2026).
type smtpBZ struct {
	cfg    MailConfig
	client *http.Client
}

func newSMTPBZ(cfg MailConfig) *smtpBZ {
	return &smtpBZ{cfg: cfg, client: &http.Client{
		Timeout: 10 * time.Second,
		// Перенаправление означало бы отправку ключа на другой адрес.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (m *smtpBZ) Send(ctx context.Context, l letter) error {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, f := range [][2]string{
		{"from", m.cfg.From}, {"name", m.cfg.FromName}, {"to", l.To},
		{"subject", l.Subject}, {"html", l.HTML}, {"text", l.Text},
	} {
		if err := form.WriteField(f[0], f[1]); err != nil {
			return err
		}
	}
	if err := form.Close(); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.cfg.APIBase+"/smtp/send", &body)
	if err != nil {
		return fmt.Errorf("mail request: %w", err)
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Authorization", m.cfg.APIKey)
	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("mail api: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		// Тело ответа может содержать адрес получателя, поэтому в ошибку и в
		// лог попадает только код.
		return fmt.Errorf("mail api: http %d", resp.StatusCode)
	}
	return nil
}

// codeLetter — письмо с кодом. Назначение указано и в теме, и в тексте: код
// входа и код привязки ведут к разным последствиям. Самого кода в теме нет —
// темы показывают уведомления и журналы почтовых служб.
func codeLetter(to accounts.Email, purpose webauth.Purpose, code, clientLabel, siteURL string) (letter, error) {
	v := codeLetterView{Code: code, Client: clientLabel, Site: siteURL, Host: strings.TrimPrefix(siteURL, "https://"), Logo: siteURL + mailLogo}
	l := letter{To: to.Address}
	switch purpose {
	case webauth.PurposeLink:
		l.Subject = "Код для привязки почты к House VPN"
		v.Title = "Привязка почты"
		v.Lead = "Введите этот код на сайте, чтобы привязать почту к своему аккаунту House VPN. После этого по ней можно будет входить."
	case webauth.PurposeReauth:
		l.Subject = "Подтверждение в House VPN"
		v.Title = "Подтвердите, что это вы"
		v.Lead = "Введите этот код на сайте, чтобы продолжить изменение настроек аккаунта."
	default:
		l.Subject = "Код для входа в House VPN"
		v.Title = "Вход на сайт"
		v.Lead = "Введите этот код на сайте, чтобы войти. Если аккаунта с этой почтой ещё нет, он создастся сам."
	}
	var html strings.Builder
	if err := codeLetterHTML.Execute(&html, v); err != nil {
		return letter{}, fmt.Errorf("render letter: %w", err)
	}
	l.HTML = html.String()
	l.Text = v.text()
	return l, nil
}

type codeLetterView struct {
	Title, Lead, Code, Client, Site, Host, Logo string
}

const codeLetterWarning = "Никому не сообщайте код, даже поддержке. Если вы ничего не запрашивали, просто удалите письмо: без кода ничего не произойдёт."

func (v codeLetterView) text() string {
	var sb strings.Builder
	sb.WriteString("House VPN — " + v.Title + "\n\n" + v.Lead + "\n\nКод: " + v.Code + "\n\n")
	sb.WriteString("Код действует 10 минут, вводить его нужно в том же браузере.\n")
	if v.Client != "" {
		sb.WriteString("Запрос из браузера: " + v.Client + ".\n")
	}
	sb.WriteString("\n" + codeLetterWarning + "\n\n" + v.Site + "\n")
	return sb.String()
}

// Письмо свёрстано таблицей со стилями в атрибутах: так его одинаково
// показывают почтовые программы. Картинка одна — логотип с самого сайта, у всех
// писем общая: по её загрузке нельзя узнать, кто открыл письмо. Пока картинки
// не показаны, на её месте пусто, а название написано текстом рядом.
var codeLetterHTML = template.Must(template.New("code").Parse(`<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light">
<title>{{.Title}}</title>
</head>
<body style="margin:0;padding:0;background:#f1ebff;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f1ebff;">
<tr><td align="center" style="padding:32px 16px;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:480px;background:#ffffff;border-radius:32px;">
<tr><td style="padding:28px 32px 0;">
<table role="presentation" cellpadding="0" cellspacing="0"><tr>
<td style="padding:0 10px 0 0;"><img src="{{.Logo}}" width="40" height="40" alt="" style="display:block;width:40px;height:40px;border:0;"></td>
<td style="font-family:Arial,Helvetica,sans-serif;font-size:20px;line-height:24px;color:#1a0f36;font-weight:bold;">House VPN</td>
</tr></table>
</td></tr>
<tr><td style="padding:20px 32px 0;font-family:Arial,Helvetica,sans-serif;font-size:26px;line-height:32px;color:#1a0f36;font-weight:bold;">{{.Title}}</td></tr>
<tr><td style="padding:12px 32px 0;font-family:Arial,Helvetica,sans-serif;font-size:16px;line-height:24px;color:#4b3f69;">{{.Lead}}</td></tr>
<tr><td style="padding:24px 32px 0;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>
<td align="center" style="padding:20px 8px;background:#f1ebff;border-radius:28px;font-family:'Courier New',Courier,monospace;font-size:36px;line-height:40px;letter-spacing:8px;color:#1a0f36;font-weight:bold;">{{.Code}}</td>
</tr></table>
</td></tr>
<tr><td style="padding:20px 32px 0;font-family:Arial,Helvetica,sans-serif;font-size:14px;line-height:21px;color:#4b3f69;">Код действует 10 минут, вводить его нужно в том же браузере.{{if .Client}}<br>Запрос из браузера: {{.Client}}.{{end}}</td></tr>
<tr><td style="padding:16px 32px 32px;font-family:Arial,Helvetica,sans-serif;font-size:14px;line-height:21px;color:#4b3f69;">` + codeLetterWarning + `</td></tr>
</table>
<p style="margin:20px 0 0;font-family:Arial,Helvetica,sans-serif;font-size:13px;line-height:20px;color:#4b3f69;"><a href="{{.Site}}" style="color:#4322a8;">{{.Host}}</a></p>
</td></tr>
</table>
</body>
</html>
`))
