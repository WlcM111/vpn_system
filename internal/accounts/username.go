package accounts

import (
	"errors"
	"regexp"
	"strings"
)

// ErrInvalidUsername — строка не может быть именем пользователя Telegram.
var ErrInvalidUsername = errors.New("invalid telegram username")

// Имя в Telegram: латиница, цифры и подчёркивание, от 4 символов (короткие
// имена продаются на Fragment) до 32, первым идёт буква.
var usernameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{3,31}$`)

// ParseUsername принимает «name», «@name» и ссылку t.me/name и возвращает имя
// без @. Это только подсказка: аккаунт определяет подтверждённый Telegram ID.
func ParseUsername(s string) (string, error) {
	s = strings.TrimSpace(s)
	low := strings.ToLower(s)
	for _, prefix := range []string{"https://", "http://"} {
		if strings.HasPrefix(low, prefix) {
			s, low = s[len(prefix):], low[len(prefix):]
		}
	}
	for _, prefix := range []string{"t.me/", "telegram.me/"} {
		if strings.HasPrefix(low, prefix) {
			s = strings.TrimSuffix(s[len(prefix):], "/")
		}
	}
	s = strings.TrimPrefix(s, "@")
	if !usernameRe.MatchString(s) {
		return "", ErrInvalidUsername
	}
	return s, nil
}

// SameUsername сравнивает имена без учёта регистра, как это делает Telegram.
func SameUsername(a, b string) bool { return strings.EqualFold(a, b) }
