package outbox

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"

	"github.com/jackc/pgx/v5/pgxpool"
)

// outboxBatchSize — размер батча публикации за один проход. Настраивается через
// env OUTBOX_BATCH_SIZE (S11). Больше батч — выше пропускная способность под
// нагрузкой, но дольше один проход.
func outboxBatchSize() int {
	v := strings.TrimSpace(os.Getenv("OUTBOX_BATCH_SIZE"))
	if v == "" {
		return 50
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 50
	}
	return n
}

// maxIdleSleep — предел паузы между проверками пустой очереди: на столько
// задерживается первое событие после затишья (новый ключ для узла, ответ бота).
const maxIdleSleep = 500 * time.Millisecond

// RunPublisher публикует события outbox, пока не отменён контекст. Работает в
// каждом сервисе: таблица общая, и остановка одного сервиса очередь не держит.
func RunPublisher(ctx context.Context, pool *pgxpool.Pool, producer *commonkafka.Producer, serviceName string) {
	if pool == nil || producer == nil {
		return
	}

	batch := outboxBatchSize()
	idleSleep := 50 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(idleSleep):
		}

		events, err := LockPending(ctx, pool, batch)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("outbox lock pending failed", "service", serviceName, "err", err)
			idleSleep = 2 * time.Second
			continue
		}

		if len(events) == 0 {
			idleSleep = min(max(idleSleep, 50*time.Millisecond)*2, maxIdleSleep)
			continue
		}
		publishBatch(ctx, pool, events, serviceName, producer.PublishBatch)
		// Полная порция — в очереди есть ещё: следующая без паузы.
		idleSleep = 50 * time.Millisecond
		if len(events) == batch {
			idleSleep = 0
		}
	}
}

// publishFunc записывает пакет и возвращает ошибку каждого сообщения.
type publishFunc func(ctx context.Context, msgs []commonkafka.Outgoing) []error

// maxPassBytes — сколько данных уходит одной записью: чуть меньше предела одной
// записи в партицию, иначе события одного ключа разошлись бы по двум записям.
const maxPassBytes = 900_000

// publishBatch публикует захваченные события по порядку.
//
// Если событие упало, последующие события того же топика и ключа в этом
// проходе не публикуются (порядок событий одного ключа), а возвращаются в
// очередь без расхода попытки и не раньше упавшего (ReleaseBlocked).
//
// Если контекст отменён (остановка сервиса), неопубликованные события
// возвращаются в очередь сразу, а не ждут истечения аренды.
func publishBatch(ctx context.Context, pool *pgxpool.Pool, events []PendingEvent, serviceName string, publish publishFunc) {
	blocked := make(map[string]time.Time, 8)
	chain := func(e PendingEvent) string { return e.Topic + "\x00" + e.MessageKey }

	for len(events) > 0 {
		if ctx.Err() != nil {
			releaseOnShutdown(pool, events, serviceName)
			return
		}
		// Порция одной записи.
		n, size := 0, 0
		for n < len(events) && (n == 0 || size+len(events[n].Payload) <= maxPassBytes) {
			size += len(events[n].Payload)
			n++
		}
		part := events[:n]
		events = events[n:]

		var send []PendingEvent
		var msgs []commonkafka.Outgoing
		for _, e := range part {
			if notBefore, ok := blocked[chain(e)]; ok {
				release(ctx, pool, e, notBefore, serviceName)
				continue
			}
			send = append(send, e)
			msgs = append(msgs, commonkafka.Outgoing{
				Topic: e.Topic, Key: e.MessageKey, Value: e.Payload, EventID: strconv.FormatInt(e.ID, 10),
			})
		}
		// Начатая запись доводится до конца и при остановке сервиса: прерванная
		// могла бы и состояться, и событие ушло бы ещё раз. Сколько она длится,
		// ограничивает продюсер.
		errs := publish(context.WithoutCancel(ctx), msgs)

		published := make([]int64, 0, len(send))
		for i, e := range send {
			err := errs[i]
			if err == nil {
				published = append(published, e.ID)
				continue
			}
			if ctx.Err() != nil {
				releaseOnShutdown(pool, []PendingEvent{e}, serviceName)
				continue
			}
			if notBefore, ok := blocked[chain(e)]; ok {
				release(ctx, pool, e, notBefore, serviceName)
				continue
			}
			if commonkafka.IsPermanent(err) {
				slog.Error("outbox event rejected by kafka", "service", serviceName, "id", e.ID, "topic", e.Topic, "err", err)
				if mErr := MarkFailed(ctx, pool, e.ID, err.Error()); mErr != nil {
					slog.Error("outbox mark failed", "service", serviceName, "id", e.ID, "err", mErr)
				}
				if sErr := SaveFailedMessage(ctx, pool, serviceName, e.Topic, e.MessageKey, "outbox", e.Payload, err.Error()); sErr != nil {
					slog.Error("outbox save failed message failed", "service", serviceName, "id", e.ID, "err", sErr)
				}
				continue
			}
			next, mErr := MarkRetry(ctx, pool, e, err.Error())
			if mErr != nil {
				// Событие останется в 'processing' и будет перезахвачено после аренды.
				slog.Error("outbox mark retry failed", "service", serviceName, "id", e.ID, "err", mErr)
				next = time.Now().Add(DefaultProcessingLease)
			}
			blocked[chain(e)] = next
		}
		if len(published) == 0 {
			continue
		}
		// Отмечаем и при остановке сервиса: иначе опубликованное ушло бы
		// ещё раз. Не удалось — после аренды событие уйдёт повторно, получатели
		// узнают его по номеру.
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := MarkPublished(mctx, pool, published...); err != nil {
			slog.Error("outbox mark published failed", "service", serviceName, "events", len(published), "err", err)
		}
		cancel()
	}
}

func release(ctx context.Context, pool *pgxpool.Pool, e PendingEvent, notBefore time.Time, serviceName string) {
	if err := ReleaseBlocked(ctx, pool, e.ID, notBefore, "blocked by earlier failed event with same key"); err != nil {
		slog.Warn("outbox release blocked event failed", "service", serviceName, "id", e.ID, "err", err)
	}
}

// releaseOnShutdown возвращает неопубликованные события в очередь при
// остановке сервиса (с собственным коротким таймаутом).
func releaseOnShutdown(pool *pgxpool.Pool, events []PendingEvent, serviceName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, e := range events {
		if err := ReleaseBlocked(ctx, pool, e.ID, time.Now(), "publisher stopped"); err != nil {
			slog.Warn("outbox release on shutdown failed; lease will expire", "service", serviceName, "id", e.ID, "err", err)
			return
		}
	}
}
