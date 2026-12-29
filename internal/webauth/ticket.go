package webauth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

// Ticket — содержимое кнопки «Подключить» в боте. Кнопка открывает страницу
// сайта, а личная ссылка подписки в адрес не попадает: там запечатанный билет,
// и сайт меняет его на ссылку по POST-запросу. Билет лежит во фрагменте адреса,
// который браузер не отправляет ни серверу, ни в Referer.
type Ticket struct {
	AccountID int64
	// Platform и Client — устройство и приложение, выбранные при выдаче:
	// страница открывается сразу на них.
	Platform string
	Client   string
	IssuedAt time.Time
}

// ticketTTL — сколько действует кнопка. После перевыпуска ссылки билеты,
// выданные раньше, не принимаются (subscription_tokens.rotated_at).
const ticketTTL = 30 * 24 * time.Hour

// ErrTicket — билет подделан, повреждён или устарел.
var ErrTicket = errors.New("invalid or expired connect ticket")

func (k *Keys) ticketAEAD() (cipher.AEAD, error) {
	block, err := aes.NewCipher(k.ticket)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Seal запечатывает билет.
func (k *Keys) Seal(t Ticket) (string, error) {
	aead, err := k.ticketAEAD()
	if err != nil {
		return "", err
	}
	choice := t.Platform + "/" + t.Client
	plain := make([]byte, 16, 16+len(choice))
	binary.BigEndian.PutUint64(plain[:8], uint64(t.AccountID))              //nolint:gosec // обратное преобразование — в Open
	binary.BigEndian.PutUint64(plain[8:16], uint64(t.IssuedAt.UnixMilli())) //nolint:gosec // время после 1970 года
	plain = append(plain, choice...)
	nonce := make([]byte, aead.NonceSize())
	_, _ = rand.Read(nonce) // crypto/rand.Read не возвращает ошибок (Go 1.24+)
	return base64.RawURLEncoding.EncodeToString(aead.Seal(nonce, nonce, plain, nil)), nil
}

// Open проверяет и раскрывает билет.
func (k *Keys) Open(s string, now time.Time) (Ticket, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Ticket{}, ErrTicket
	}
	aead, err := k.ticketAEAD()
	if err != nil {
		return Ticket{}, err
	}
	if len(raw) < aead.NonceSize() {
		return Ticket{}, ErrTicket
	}
	plain, err := aead.Open(nil, raw[:aead.NonceSize()], raw[aead.NonceSize():], nil)
	if err != nil || len(plain) < 16 {
		return Ticket{}, ErrTicket
	}
	platform, client, _ := strings.Cut(string(plain[16:]), "/")
	t := Ticket{
		Platform:  platform,
		Client:    client,
		AccountID: int64(binary.BigEndian.Uint64(plain[:8])),                         //nolint:gosec // записано Seal
		IssuedAt:  time.UnixMilli(int64(binary.BigEndian.Uint64(plain[8:16]))).UTC(), //nolint:gosec // записано Seal
	}
	if age := now.Sub(t.IssuedAt); age > ticketTTL || age < -5*time.Minute {
		return Ticket{}, ErrTicket
	}
	return t, nil
}

// ConnectURL — адрес страницы подключения с билетом.
func (k *Keys) ConnectURL(publicURL string, t Ticket) (string, error) {
	sealed, err := k.Seal(t)
	if err != nil {
		return "", err
	}
	return publicURL + "/connect#t=" + sealed, nil
}
