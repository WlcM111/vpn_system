//go:build integration

package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// fakeKafka отвечает заданной ошибкой и запоминает, что ей отправили.
type fakeKafka struct {
	err  error
	wait bool // не отвечать, пока не выйдет время
	sent int
}

func (f *fakeKafka) PublishJSON(ctx context.Context, _, _ string, _ any) error {
	f.sent++
	if f.wait {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.err
}

type testCommand struct {
	Type       string `json:"type"`
	CommandID  string `json:"command_id"`
	TelegramID int64  `json:"telegram_id"`
}

func TestCommandWaitsForKafka(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	cmd := testCommand{Type: "subscription.start_trial", CommandID: "c-1", TelegramID: 77}
	queued := func() (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_outbox`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Kafka отвечает — в очередь ничего не ложится.
	if err := NewCommands(&fakeKafka{}, pool).PublishJSON(ctx, "subscription.commands", "77", cmd); err != nil || queued() != 0 {
		t.Fatalf("healthy kafka: err=%v queued=%d", err, queued())
	}

	// Не отвечает — команда ждёт в outbox целиком, с тем же номером.
	if err := NewCommands(&fakeKafka{err: errors.New("connection refused")}, pool).PublishJSON(ctx, "subscription.commands", "77", cmd); err != nil {
		t.Fatal(err)
	}
	events, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(events) != 1 {
		t.Fatalf("queued events: %d, %v", len(events), err)
	}
	var got testCommand
	if err := json.Unmarshal(events[0].Payload, &got); err != nil || got != cmd {
		t.Fatalf("payload %s: %v", events[0].Payload, err)
	}
	if events[0].Topic != "subscription.commands" || events[0].MessageKey != "77" {
		t.Fatalf("event %+v", events[0])
	}
	var eventType string
	if err := pool.QueryRow(ctx, `SELECT event_type FROM event_outbox WHERE id = $1`, events[0].ID).Scan(&eventType); err != nil || eventType != cmd.Type {
		t.Fatalf("event type %q: %v", eventType, err)
	}

	// Человек закрыл страницу, пока ждали Kafka: нажатие всё равно сохранено.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := NewCommands(&fakeKafka{wait: true}, pool).PublishJSON(short, "billing.commands", "78", cmd); err != nil || queued() != 2 {
		t.Fatalf("closed page: err=%v queued=%d", err, queued())
	}

	// Kafka не примет такое сообщение никогда: хранить его незачем.
	if err := NewCommands(&fakeKafka{err: kafkago.MessageSizeTooLarge}, pool).PublishJSON(ctx, "billing.commands", "78", cmd); !errors.Is(err, kafkago.MessageSizeTooLarge) || queued() != 2 {
		t.Fatalf("rejected message: err=%v queued=%d", err, queued())
	}

	// Нет ни Kafka, ни базы — об этом говорится прямо.
	pool.Close()
	down := errors.New("connection refused")
	if err := NewCommands(&fakeKafka{err: down}, pool).PublishJSON(ctx, "billing.commands", "78", cmd); !errors.Is(err, down) {
		t.Fatalf("no kafka and no database: %v", err)
	}
}
