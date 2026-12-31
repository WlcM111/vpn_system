//go:build integration

package tg_bot_gateway

import (
	"context"
	"fmt"
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	kafkago "github.com/segmentio/kafka-go"
)

// Повторная доставка не превращается во второе сообщение человеку, а
// неотправленное не считается отправленным.
func TestNotificationIsDeliveredOnce(t *testing.T) {
	e := newDBEnv(t)
	ctx := context.Background()
	e.say(5001, "one", "/start")
	before := len(e.ft.sent("sendMessage"))
	n := &kafkacontracts.TgNotification{TelegramID: 5001, Message: "✅ Оплата прошла успешно!"}
	event := func(id string, offset int64) commonkafka.Message {
		return commonkafka.Message{
			Topic: "tg.notifications", Key: []byte("5001"), Offset: offset, Time: time.UnixMilli(1_000_000),
			Headers: []kafkago.Header{{Key: commonkafka.EventIDHeader, Value: []byte(id)}},
		}
	}
	deliver := func(m commonkafka.Message, want int) {
		t.Helper()
		if err := e.deliverOnce(ctx, m, n); err != nil {
			t.Fatal(err)
		}
		if got := len(e.ft.sent("sendMessage")) - before; got != want {
			t.Fatalf("отправлено %d, нужно %d", got, want)
		}
	}
	deliver(event("7", 1), 1)
	deliver(event("7", 1), 1) // группу разделили заново
	deliver(event("7", 5), 1) // событие опубликовано ещё раз
	deliver(event("8", 6), 2) // то же содержание, но другое событие

	// Сообщение мимо outbox узнаётся по месту в журнале Kafka.
	plain := commonkafka.Message{Topic: "tg.notifications", Key: []byte("5001"), Offset: 7, Time: time.UnixMilli(1_000_001)}
	deliver(plain, 3)
	deliver(plain, 3)

	// Telegram недоступен: сообщение остаётся в очереди и уходит со второй попытки.
	broken := ""
	e.ft.set(func(ft *fakeTelegram) { ft.fail = &broken })
	if err := e.deliverOnce(ctx, event("9", 8), n); err == nil {
		t.Fatal("неотправленное сообщение принято за отправленное")
	}
	e.ft.set(func(ft *fakeTelegram) { ft.fail = nil })
	sent := len(e.ft.sent("sendMessage")) - before
	deliver(event("9", 8), sent+1)
	deliver(event("9", 8), sent+1)
	if got := e.count(`SELECT count(*) FROM processed_messages WHERE source = 'tg-bot-gateway'`); got != 4 {
		t.Fatal(fmt.Sprint("отмечено сообщений: ", got))
	}
}
