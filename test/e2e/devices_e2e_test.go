//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// Сквозной путь устройств: у каждого свои ключи, шестому места нет, купленное
// место его впускает, а повтор уведомления провайдера второе место не даёт.
func TestE2EDevicePlaces(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("подключение к БД: %v", err)
	}
	defer pool.Close()
	waitForServices(t)
	registerNode(t)
	registerPoolItem(t)

	telegramID := time.Now().UnixNano()%1_000_000_000 + 920_000_000_000
	plan := uuid.NewString()
	publishPlategaCheckout(t, telegramID, plan)
	payPlatega(t, pool, plan, "89")
	waitForActiveSubscription(t, pool, telegramID)
	token := fetchToken(t, pool, telegramID)

	device := func(n int) string { return fmt.Sprintf("e2e-%d-%d", telegramID, n) }
	owners := map[string]int{}
	for n := 1; n <= 5; n++ {
		keys := feedKeys(fetchFeed(t, token, device(n)))
		if len(keys) != 1 {
			t.Fatalf("устройство %d получило ключей: %d", n, len(keys))
		}
		for k := range keys {
			if other, taken := owners[k]; taken {
				t.Fatalf("у устройств %d и %d один ключ", other, n)
			}
			owners[k] = n
		}
		// Повторное обновление места не занимает и ключ не меняет.
		if again := feedKeys(fetchFeed(t, token, device(n))); len(again) != 1 || again[one(keys)] != 1 {
			t.Fatalf("устройство %d: ключ после обновления другой", n)
		}
	}
	if body := fetchFeed(t, token, device(6)); len(feedKeys(body)) != 0 {
		t.Fatalf("шестое устройство получило доступ:\n%s", body)
	}

	// Покупка места.
	order := uuid.NewString()
	publishBilling(t, telegramID, map[string]any{
		"type": "billing.create_device_checkout", "command_id": order, "telegram_id": telegramID,
		"extend": false, "return_url": "https://t.me/vpn_house_bot", "payment_provider": "platega", "channel": "bot",
	})
	paymentID := payPlatega(t, pool, order, "29")
	waitUntil(t, "место после оплаты", func() bool { return placesOf(t, pool, telegramID) == 1 })
	if keys := feedKeys(fetchFeed(t, token, device(6))); len(keys) != 1 || owners[one(keys)] != 0 {
		t.Fatalf("шестое устройство после покупки: ключи %v", keys)
	}
	if body := fetchFeed(t, token, device(7)); len(feedKeys(body)) != 0 {
		t.Fatalf("седьмое устройство получило доступ:\n%s", body)
	}
	if code := sendPlategaCallbackFor(t, paymentID, order, plategaSecret, "29"); code != http.StatusOK {
		t.Fatalf("повторный колбэк: %d", code)
	}
	time.Sleep(3 * time.Second)
	if n := placesOf(t, pool, telegramID); n != 1 {
		t.Fatalf("после повтора уведомления мест: %d", n)
	}
}

var uuidRe = regexp.MustCompile(`(?:vless|hysteria2)://([0-9a-f-]{36})@`)

// feedKeys — разные ключи в подписке. Строки-пояснения ключей не содержат.
func feedKeys(body string) map[string]int {
	keys := map[string]int{}
	for _, m := range uuidRe.FindAllStringSubmatch(body, -1) {
		if m[1] != "00000000-0000-0000-0000-000000000000" {
			keys[m[1]] = 1
		}
	}
	return keys
}

func one(keys map[string]int) string {
	for k := range keys {
		return k
	}
	return ""
}

func placesOf(t *testing.T, pool *pgxpool.Pool, accountID int64) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM subscription_device_places WHERE account_id = $1 AND paid_until > now()`, accountID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// payPlatega ждёт счёт заказа, проверяет сумму и подтверждает оплату.
func payPlatega(t *testing.T, pool *pgxpool.Pool, orderID, amount string) string {
	t.Helper()
	var paymentID, got string
	waitUntil(t, "счёт Platega", func() bool {
		return pool.QueryRow(context.Background(), `
			SELECT payment_id, trim_scale(amount_value)::text FROM payments
			WHERE order_id = $1 AND status = 'pending' AND payment_id <> ''`, orderID).Scan(&paymentID, &got) == nil
	})
	if got != amount {
		t.Fatalf("сумма счёта %s ₽, ожидалось %s ₽", got, amount)
	}
	setStubStatus(t, "platega", paymentID, "CONFIRMED")
	if code := sendPlategaCallbackFor(t, paymentID, orderID, plategaSecret, amount); code != http.StatusOK {
		t.Fatalf("колбэк: %d", code)
	}
	return paymentID
}

func publishBilling(t *testing.T, telegramID int64, cmd map[string]any) {
	t.Helper()
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	w := &kafka.Writer{Addr: kafka.TCP(kafkaBroker), Topic: "billing.commands", Balancer: &kafka.LeastBytes{}}
	defer func() { _ = w.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(fmt.Sprint(telegramID)), Value: raw}); err != nil {
		t.Fatalf("публикация команды: %v", err)
	}
}
