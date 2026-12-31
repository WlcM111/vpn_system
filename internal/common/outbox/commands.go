package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// directLimit — сколько команда ждёт Kafka: дольше человек смотрел бы на
	// кнопку, которая не отвечает.
	directLimit = 3 * time.Second
	// storeLimit — сколько даётся базе, чтобы сохранить команду.
	storeLimit = 3 * time.Second
)

// publisher отправляет сообщение в Kafka.
type publisher interface {
	PublishJSON(ctx context.Context, topic, key string, v any) error
}

// Commands отправляет команды, которые человек дал нажатием или переходом по
// ссылке: пробный период, счёт, приглашение друга.
//
// Обычно команда уходит прямо в Kafka. Если Kafka не отвечает — перезапускается
// при обновлении, недоступна, — команда ложится в outbox и уйдёт сама, когда
// Kafka вернётся. Раньше такое нажатие пропадало: человек видел отказ, а
// приглашение друга терялось молча.
//
// Kafka может принять команду и не успеть ответить, тогда та придёт дважды.
// Второй раз она не выполнится: номер команды тот же (MessageID).
type Commands struct {
	kafka publisher
	pool  *pgxpool.Pool
}

func NewCommands(kafka publisher, pool *pgxpool.Pool) *Commands {
	return &Commands{kafka: kafka, pool: pool}
}

func (c *Commands) PublishJSON(ctx context.Context, topic, key string, v any) error {
	direct, cancel := context.WithTimeout(ctx, directLimit)
	defer cancel()
	err := c.kafka.PublishJSON(direct, topic, key, v)
	if err == nil || commonkafka.IsPermanent(err) {
		return err
	}
	// Запрос мог закончиться, пока ждали Kafka, но нажатие уже сделано.
	store, cancelStore := context.WithTimeout(context.WithoutCancel(ctx), storeLimit)
	defer cancelStore()
	if sErr := c.store(store, topic, key, v); sErr != nil {
		return errors.Join(err, sErr)
	}
	slog.Warn("kafka does not answer, the command waits in the outbox", "topic", topic, "key", key, "err", err)
	return nil
}

func (c *Commands) store(ctx context.Context, topic, key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return fmt.Errorf("read command type: %w", err)
	}
	if head.Type == "" {
		head.Type = topic
	}
	return pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		return AddTx(ctx, tx, Event{
			AggregateType: "command", AggregateID: key, Topic: topic, MessageKey: key,
			EventType: head.Type, Payload: json.RawMessage(raw),
		})
	})
}
