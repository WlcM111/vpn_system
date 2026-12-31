package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RunCleanup периодически удаляет опубликованные события outbox, старые записи
// идемпотентности (processed_messages) и остальные журналы (см. cleanupOnce).
// Без этого таблицы растут бесконечно, раздувая индексы и замедляя vacuum
// (S9/S11).
//
// Безопасность: удаляем только status='published' старше outbox-TTL и
// processed_messages старше inbox-TTL. Inbox-TTL должен быть БОЛЬШЕ Kafka
// retention — иначе теоретически возможна повторная доставка сообщения, чья
// запись идемпотентности уже удалена. По умолчанию 30 дней (Kafka retention
// обычно 7 дней), что безопасно.
//
// Блокирующая: вызывать в горутине. Достаточно запускать в ОДНОМ сервисе
// (например vpn-orchestrator), т.к. таблицы общие. Если запустить в нескольких —
// тоже безопасно (DELETE идемпотентен), просто лишняя работа.
func RunCleanup(ctx context.Context, pool *pgxpool.Pool) {
	if pool == nil {
		return
	}

	interval := envDurationCleanup("OUTBOX_CLEANUP_INTERVAL", time.Hour)
	outboxTTL := envDurationCleanup("OUTBOX_PUBLISHED_TTL", 7*24*time.Hour)
	inboxTTL := envDurationCleanup("INBOX_PROCESSED_TTL", 30*24*time.Hour)
	syncTTL := envDurationCleanup("NODE_SYNC_RESULTS_TTL", 14*24*time.Hour)

	// первый прогон сразу
	cleanupOnce(ctx, pool, outboxTTL, inboxTTL, syncTTL)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleanupOnce(ctx, pool, outboxTTL, inboxTTL, syncTTL)
		}
	}
}

// journal — журнал, который чистится по сроку.
type journal struct {
	table string
	// where — какие строки уже не нужны; $1 — срок хранения.
	where string
	ttl   time.Duration
}

const (
	// cleanupBatch строк удаляется одной короткой транзакцией: большой DELETE
	// держит блокировки и не укладывается в отведённое время — и тогда не
	// удаляет ничего, а таблица растёт дальше.
	cleanupBatch = 5000
	// cleanupPassLimit — сколько длится один проход по всем журналам.
	cleanupPassLimit = 10 * time.Minute
)

func cleanupOnce(ctx context.Context, pool *pgxpool.Pool, outboxTTL, inboxTTL, syncTTL time.Duration) {
	const month = 30 * 24 * time.Hour
	cctx, cancel := context.WithTimeout(ctx, cleanupPassLimit)
	defer cancel()

	for _, j := range []journal{
		{"event_outbox", "status = 'published' AND published_at < now() - $1::interval", outboxTTL},
		{"processed_messages", "processed_at < now() - $1::interval", inboxTTL},
		// Счётчики попыток сообщений, которые давно обработаны или в DLT.
		{"consumer_attempts", "updated_at < now() - $1::interval", inboxTTL},
		// Результаты команд узлам нужны только для разбора последних дней.
		{"vpn_node_sync_results", "created_at < now() - $1::interval", syncTTL},
		// Тела вебхуков и отвергнутых сообщений — для разбора обращений.
		{"failed_messages", "created_at < now() - $1::interval", 6 * month},
		{"billing_webhook_events", "received_at < now() - $1::interval", 6 * month},
		{"crypto_webhook_events", "received_at < now() - $1::interval", 6 * month},
		{"billing_checkout_requests", "created_at < now() - $1::interval", 6 * month},
	} {
		deleted, err := j.clean(cctx, pool)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Error("journal cleanup failed", "table", j.table, "deleted", deleted, "err", err)
		case deleted > 0:
			slog.Info("journal cleanup done", "table", j.table, "deleted", deleted)
		}
	}
}

// clean удаляет устаревшие строки порциями. Таблицы может не быть: общий пакет
// работает и там, где миграции другого сервиса не применялись.
func (j journal) clean(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	if j.ttl <= 0 {
		return 0, nil
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, j.table).Scan(&exists); err != nil || !exists {
		return 0, err
	}
	var total int64
	for {
		tag, err := pool.Exec(ctx, fmt.Sprintf(`
			DELETE FROM %s WHERE ctid = ANY (ARRAY(
				SELECT ctid FROM %s WHERE %s LIMIT %d
			))
		`, j.table, j.table, j.where, cleanupBatch), intervalString(j.ttl))
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < cleanupBatch {
			return total, nil
		}
	}
}

// intervalString переводит duration в строку для Postgres interval ('3600 seconds').
func intervalString(d time.Duration) string {
	return strconv.FormatInt(int64(d.Seconds()), 10) + " seconds"
}

func envDurationCleanup(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
