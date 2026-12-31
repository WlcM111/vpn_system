package outbox

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	AggregateType string
	AggregateID   string
	Topic         string
	MessageKey    string
	EventType     string
	Payload       any
}

func AddTx(ctx context.Context, tx pgx.Tx, e Event) error {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO event_outbox (
			aggregate_type, aggregate_id, topic, message_key, event_type, payload
		) VALUES ($1,$2,$3,$4,$5,$6::jsonb)
	`, e.AggregateType, e.AggregateID, e.Topic, e.MessageKey, e.EventType, string(payload))
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func MarkProcessed(ctx context.Context, tx pgx.Tx, source, messageID, messageType string) (bool, error) {
	if source == "" || messageID == "" {
		return false, fmt.Errorf("source and messageID are required")
	}
	ct, err := tx.Exec(ctx, `
		INSERT INTO processed_messages (message_id, source, message_type)
		VALUES ($1, $2, $3)
		ON CONFLICT (message_id) DO NOTHING
	`, inboxKey(source, messageID), source, messageType)
	if err != nil {
		return false, fmt.Errorf("mark processed: %w", err)
	}
	return ct.RowsAffected() == 1, nil
}

func inboxKey(source, messageID string) string { return source + ":" + messageID }

// IsProcessed — обработал ли сервис source сообщение messageID.
func IsProcessed(ctx context.Context, pool *pgxpool.Pool, source, messageID string) (bool, error) {
	var done bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM processed_messages WHERE message_id = $1)
	`, inboxKey(source, messageID)).Scan(&done); err != nil {
		return false, fmt.Errorf("check processed: %w", err)
	}
	return done, nil
}

type PendingEvent struct {
	ID         int64
	Topic      string
	MessageKey string
	Payload    []byte
	Attempts   int
}

// DefaultProcessingLease — через сколько событие, захваченное публикатором,
// но не отмеченное ни опубликованным, ни отложенным, снова берётся в работу.
// Публикация одного события занимает миллисекунды, а таймаут продюсера —
// секунды, поэтому двух минут достаточно с большим запасом.
const DefaultProcessingLease = 2 * time.Minute

// claimLockKey — advisory-lock на время захвата порции. Публикаторов несколько
// (по одному в каждом сервисе), и захватывать они обязаны по очереди: иначе один
// берёт событие, а второй в тот же миг — следующее событие того же ключа.
const claimLockKey int64 = 776644221102

// LockPending захватывает события к публикации: ожидающие (pending/retry,
// срок попытки наступил) и брошенные — 'processing' с истёкшей арендой
// (публикатор упал или был остановлен между захватом и отметкой результата).
func LockPending(ctx context.Context, pool *pgxpool.Pool, limit int) ([]PendingEvent, error) {
	return LockPendingWithLease(ctx, pool, limit, DefaultProcessingLease)
}

// LockPendingWithLease — LockPending с явной длительностью аренды.
//
// ПОРЯДОК. События одного топика и ключа (одного человека, одного узла) уходят
// в Kafka строго в том порядке, в каком записаны. Поэтому событие не
// захватывается, пока более раннее событие того же ключа публикует кто-то другой
// или оно ждёт повтора. Раньше публикаторы разбирали очередь наперегонки, и
// «доступ отозван» мог обогнать «подписка оплачена».
func LockPendingWithLease(ctx context.Context, pool *pgxpool.Pool, limit int, lease time.Duration) ([]PendingEvent, error) {
	if lease <= 0 {
		lease = DefaultProcessingLease
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Отдельным запросом: снимок следующего обязан видеть всё, что захватил
	// предыдущий владелец блокировки.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, claimLockKey); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		WITH busy AS (
			SELECT DISTINCT topic, message_key
			FROM event_outbox
			WHERE (status IN ('pending','retry') AND next_attempt_at > now())
			   OR (status = 'processing' AND locked_at >= now() - $2::interval)
		), picked AS (
			SELECT id
			FROM event_outbox e
			WHERE ((status IN ('pending','retry') AND next_attempt_at <= now())
			   OR (status = 'processing' AND locked_at IS NOT NULL AND locked_at < now() - $2::interval))
			  AND NOT EXISTS (SELECT 1 FROM busy b WHERE b.topic = e.topic AND b.message_key = e.message_key)
			ORDER BY id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE event_outbox o
		SET status = 'processing', attempts = attempts + 1, locked_at = now()
		FROM picked
		WHERE o.id = picked.id
		  -- Строку могла держать чужая транзакция, и выборка её пропустила:
		  -- события после неё ждут.
		  AND NOT EXISTS (
			SELECT 1 FROM event_outbox p
			WHERE p.topic = o.topic AND p.message_key = o.message_key AND p.id < o.id
			  AND p.status IN ('pending','retry','processing')
			  AND (p.status <> 'processing' OR p.locked_at IS NOT NULL)
			  AND p.id NOT IN (SELECT id FROM picked)
		  )
		RETURNING o.id, o.topic, o.message_key, o.payload, o.attempts
	`, limit, strconv.FormatInt(lease.Milliseconds(), 10)+" milliseconds")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingEvent
	for rows.Next() {
		var e PendingEvent
		if err := rows.Scan(&e.ID, &e.Topic, &e.MessageKey, &e.Payload, &e.Attempts); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// UPDATE … RETURNING порядка не обещает.
	slices.SortFunc(out, func(a, b PendingEvent) int { return cmp.Compare(a.ID, b.ID) })
	return out, tx.Commit(ctx)
}

// MarkPublished отмечает события опубликованными.
func MarkPublished(ctx context.Context, pool *pgxpool.Pool, ids ...int64) error {
	_, err := pool.Exec(ctx, `
		UPDATE event_outbox
		SET status='published', published_at=now(), last_error='', locked_at=NULL
		WHERE id = ANY($1)
	`, ids)
	return err
}

// maxRetryPause — предел паузы между попытками. Больше незачем: повтор стоит
// один запрос, а Kafka после перезапуска должна получить накопленное сразу.
const maxRetryPause = time.Minute

// retryPause — пауза после attempts неудач подряд. Переменная — для тестов.
var retryPause = func(attempts int) time.Duration {
	return min(time.Duration(1<<min(max(attempts, 1), 10))*time.Second, maxRetryPause)
}

// MarkRetry откладывает событие после неудачной публикации и возвращает время
// следующей попытки. Число попыток не ограничено: пока Kafka недоступна,
// события ждут. Раньше после двадцатой попытки (около трёх часов простоя) они
// навсегда становились failed — вместе с подтверждёнными оплатами.
func MarkRetry(ctx context.Context, pool *pgxpool.Pool, e PendingEvent, errText string) (time.Time, error) {
	var next time.Time
	err := pool.QueryRow(ctx, `
		UPDATE event_outbox
		SET status = 'retry', next_attempt_at = now() + $3::interval, last_error = $2, locked_at = NULL
		WHERE id = $1
		RETURNING next_attempt_at
	`, e.ID, errText, strconv.FormatInt(retryPause(e.Attempts).Milliseconds(), 10)+" milliseconds").Scan(&next)
	return next, err
}

// MarkFailed снимает с публикации событие, которое Kafka не примет никогда
// (например, больше предельного размера): остальные события того же ключа не
// должны стоять за ним вечно. О нём сообщает алерт OutboxEventsFailed.
func MarkFailed(ctx context.Context, pool *pgxpool.Pool, id int64, errText string) error {
	_, err := pool.Exec(ctx, `
		UPDATE event_outbox SET status = 'failed', last_error = $2, locked_at = NULL WHERE id = $1
	`, id, errText)
	return err
}

// ReleaseBlocked возвращает в очередь событие, которое в этом проходе не
// публиковалось, потому что раньше по тому же ключу упало другое событие
// (дефект D2). Попытка не засчитывается. Следующая попытка — не раньше, чем у
// упавшего события того же ключа, чтобы сохранить порядок.
func ReleaseBlocked(ctx context.Context, pool *pgxpool.Pool, id int64, notBefore time.Time, reason string) error {
	_, err := pool.Exec(ctx, `
		UPDATE event_outbox
		SET status = CASE WHEN attempts > 1 THEN 'retry' ELSE 'pending' END,
		    attempts = GREATEST(attempts - 1, 0),
		    next_attempt_at = GREATEST($2, now()),
		    last_error = $3,
		    locked_at = NULL
		WHERE id = $1 AND status = 'processing'
	`, id, notBefore.UTC(), reason)
	return err
}

func SaveFailedMessage(ctx context.Context, pool *pgxpool.Pool, source, topic, key, messageType string, payload []byte, errText string) error {
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	if !json.Valid(payload) {
		b, _ := json.Marshal(map[string]string{"raw": string(payload)})
		payload = b
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO failed_messages (source, topic, message_key, message_type, payload, error)
		VALUES ($1,$2,$3,$4,$5::jsonb,$6)
	`, source, topic, key, messageType, string(payload), errText)
	return err
}
