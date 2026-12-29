// Package webauth — подтверждение входа на сайт кодом и ссылки сайта, которые
// выдаёт бот. Пакет общий для двух сервисов: web-gateway начинает операцию и
// проверяет код, бот подтверждает владельца Telegram и присылает код ему.
package webauth

import (
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Keys — ключи, полученные из HOUSE_WEB_SECRET. Для каждого назначения свой:
// значение, посчитанное для одного, не подходит для другого.
type Keys struct {
	code   []byte
	ticket []byte
	digest []byte
}

// ErrSecret — секрет не задан или короче 32 байт.
var ErrSecret = errors.New("HOUSE_WEB_SECRET must be at least 64 hex characters (openssl rand -hex 32)")

// NewKeys разбирает секрет.
func NewKeys(secret string) (*Keys, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(secret))
	if err != nil || len(raw) < 32 {
		return nil, ErrSecret
	}
	k := &Keys{}
	for info, dst := range map[string]*[]byte{"code": &k.code, "connect-ticket": &k.ticket, "digest": &k.digest} {
		if *dst, err = hkdf.Key(sha256.New, raw, nil, "house-vpn/"+info+"/v1", 32); err != nil {
			return nil, fmt.Errorf("derive %s key: %w", info, err)
		}
	}
	return k, nil
}

// Digest — хеш значения, по которому без секрета его не подобрать: адрес сети,
// устройство, почта в счётчиках. scope не даёт совпасть значениям разного рода.
func (k *Keys) Digest(scope, value string) []byte {
	return mac(k.digest, scope, value)
}

func mac(key []byte, parts ...string) []byte {
	h := hmac.New(sha256.New, key)
	for _, p := range parts {
		// Длина перед значением: «ab»+«c» и «a»+«bc» дают разный результат.
		_, _ = fmt.Fprintf(h, "%d:%s|", len(p), p)
	}
	return h.Sum(nil)
}

// NewToken — случайное значение 256 бит для cookie и ссылок.
func NewToken() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b) // crypto/rand.Read не возвращает ошибок (Go 1.24+)
	return base64.RawURLEncoding.EncodeToString(b)
}

// HashToken — в таком виде случайное значение хранится. Подобрать 256 бит
// нельзя, поэтому секрет не нужен.
func HashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

const codeDigits = 6

// newCode — одноразовый код из криптографического генератора.
func newCode() string {
	n, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		panic(err) // недостижимо: rand.Reader не возвращает ошибок (Go 1.24+)
	}
	return fmt.Sprintf("%0*d", codeDigits, n)
}

// NormalizeCode убирает пробелы и дефисы: код часто копируют вместе с ними.
func NormalizeCode(s string) (string, bool) {
	s = strings.NewReplacer(" ", "", "-", "", "\u00a0", "").Replace(strings.TrimSpace(s))
	if len(s) != codeDigits || strings.Trim(s, "0123456789") != "" {
		return "", false
	}
	return s, true
}
