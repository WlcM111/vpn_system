package accounts

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/mail"
	"regexp"
	"strings"
	"unicode"
)

// Email — адрес почты. Address показывается человеку и подставляется в письмо,
// Key — тот же адрес строчными буквами: по нему ищется аккаунт.
type Email struct {
	Address string
	Key     string
}

// ErrInvalidEmail — строка не похожа на адрес почты.
var ErrInvalidEmail = errors.New("invalid email")

// ParseEmail проверяет адрес и приводит его к одному виду.
//
// Вход выполняется только по точному адресу. Псевдонимы («name+tag@»)
// намеренно не приводятся к основному ящику: у части почтовых служб это разные
// ящики разных людей, и человек попал бы в чужой аккаунт.
func ParseEmail(s string) (Email, error) {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > 254 || strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return Email{}, ErrInvalidEmail
	}
	at := strings.LastIndexByte(s, '@')
	if at < 1 || at > 64 || !isASCII(s) {
		return Email{}, ErrInvalidEmail
	}
	domain := strings.ToLower(s[at+1:])
	if !domainRe.MatchString(domain) {
		return Email{}, ErrInvalidEmail
	}
	addr := s[:at] + "@" + domain
	parsed, err := mail.ParseAddress(addr)
	if err != nil || parsed.Address != addr || parsed.Name != "" {
		return Email{}, ErrInvalidEmail
	}
	return Email{Address: addr, Key: strings.ToLower(addr)}, nil
}

// domainRe — доменное имя из двух и более частей: буквы, цифры, дефис внутри.
var domainRe = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]{0,61}[a-z0-9]$`)

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// Domain — домен адреса.
func (e Email) Domain() string { return e.Key[strings.LastIndexByte(e.Key, '@')+1:] }

// Masked — адрес для показа вне сессии владельца: «i***v@example.com».
func (e Email) Masked() string { return MaskEmail(e.Address) }

// MaskEmail скрывает середину имени ящика.
func MaskEmail(addr string) string {
	at := strings.LastIndexByte(addr, '@')
	if at < 1 {
		return "***"
	}
	local := addr[:at]
	if len(local) <= 2 {
		return local[:1] + "***" + addr[at:]
	}
	return local[:1] + "***" + local[len(local)-1:] + addr[at:]
}

// yandexDomains — адреса на этих доменах ведут в один ящик Яндекса.
var yandexDomains = map[string]bool{
	"ya.ru": true, "yandex.ru": true, "yandex.com": true, "yandex.by": true,
	"yandex.kz": true, "yandex.ua": true, "narod.ru": true,
}

// MailboxClaim — ключ почтового ящика для правила «один пробный период на
// человека». Здесь псевдонимы приводятся к одному ящику: ошибка в эту сторону
// лишь потребует подтвердить Telegram, а доступа к чужому аккаунту не даёт.
// Хранится хеш, а не сам адрес.
func (e Email) MailboxClaim() string {
	at := strings.LastIndexByte(e.Key, '@')
	local, domain := e.Key[:at], e.Key[at+1:]
	if i := strings.IndexByte(local, '+'); i > 0 {
		local = local[:i]
	}
	switch {
	case domain == "gmail.com" || domain == "googlemail.com":
		local, domain = strings.ReplaceAll(local, ".", ""), "gmail.com"
	case yandexDomains[domain]:
		local, domain = strings.ReplaceAll(local, ".", "-"), "yandex.ru"
	}
	sum := sha256.Sum256([]byte(local + "@" + domain))
	return "em:" + hex.EncodeToString(sum[:])
}
