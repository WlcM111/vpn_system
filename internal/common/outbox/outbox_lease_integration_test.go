//go:build integration

package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"

	"github.com/jackc/pgx/v5/pgxpool"
	kafkago "github.com/segmentio/kafka-go"
)

// ============================================================================
// Дефекты D1/D2: аренда захваченных событий и возврат заблокированных
// событий без расхода попыток.
// ============================================================================

func addEvents(t *testing.T, pool *pgxpool.Pool, topic, key string, n int) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := AddTx(ctx, tx, Event{
			AggregateType: "test", AggregateID: key, Topic: topic, MessageKey: key,
			EventType: "test.event", Payload: map[string]int{"n": i},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func eventState(t *testing.T, pool *pgxpool.Pool, id int64) (string, int) {
	t.Helper()
	var status string
	var attempts int
	if err := pool.QueryRow(context.Background(), `SELECT status, attempts FROM event_outbox WHERE id=$1`, id).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	return status, attempts
}

// D1: событие, захваченное упавшим публикатором, не остаётся в 'processing'
// навсегда — после аренды его забирает следующий проход.
func TestLeaseReclaimsAbandonedProcessing(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	addEvents(t, pool, "t.topic", "k1", 1)

	first, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim: %v %v", first, err)
	}
	// Публикатор «упал»: ни MarkPublished, ни MarkRetry не вызваны.
	again, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(again) != 0 {
		t.Fatalf("fresh lease must not be reclaimed: %v %v", again, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE event_outbox SET locked_at = now() - interval '2 minutes' WHERE id=$1`, first[0].ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != first[0].ID || reclaimed[0].Attempts != 2 {
		t.Fatalf("abandoned event not reclaimed: %+v %v", reclaimed, err)
	}
	if err := MarkPublished(ctx, pool, reclaimed[0].ID); err != nil {
		t.Fatal(err)
	}
	var lockedAt *time.Time
	_ = pool.QueryRow(ctx, `SELECT locked_at FROM event_outbox WHERE id=$1`, first[0].ID).Scan(&lockedAt)
	if lockedAt != nil {
		t.Fatal("locked_at must be cleared after publish")
	}
}

// Строки, зависшие до миграции (locked_at IS NULL), сами не перезапускаются.
func TestLegacyProcessingRowsAreNotAutoRepublished(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	addEvents(t, pool, "t.topic", "legacy", 1)
	if _, err := pool.Exec(ctx, `UPDATE event_outbox SET status='processing', locked_at=NULL, attempts=1`); err != nil {
		t.Fatal(err)
	}
	got, err := LockPendingWithLease(ctx, pool, 10, time.Millisecond)
	if err != nil || len(got) != 0 {
		t.Fatalf("legacy processing row republished: %v %v", got, err)
	}
}

// each превращает функцию «опубликовать одно» в пакетную.
func each(fn func(e commonkafka.Outgoing) error) publishFunc {
	return func(_ context.Context, msgs []commonkafka.Outgoing) []error {
		errs := make([]error, len(msgs))
		for i, m := range msgs {
			errs[i] = fn(m)
		}
		return errs
	}
}

func makeDue(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE event_outbox SET next_attempt_at = now() WHERE status IN ('pending','retry')`); err != nil {
		t.Fatal(err)
	}
}

// Пока Kafka недоступна, события ждут сколько угодно и не теряются: раньше
// после двадцатой попытки они навсегда становились failed. Заблокированные
// события того же ключа попыток не расходуют, порядок сохраняется.
func TestOutageKeepsEventsAndOrder(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	addEvents(t, pool, "t.topic", "user-1", 3)

	var published []string
	for pass := 0; pass < 30; pass++ {
		makeDue(t, pool)
		events, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) == 0 {
			break
		}
		publishBatch(ctx, pool, events, "test", each(func(e commonkafka.Outgoing) error {
			if pass < 25 {
				return errors.New("kafka down")
			}
			published = append(published, e.EventID)
			return nil
		}))
		if pass == 24 {
			var pause float64
			if err := pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM next_attempt_at - now()) FROM event_outbox WHERE id = 1`).Scan(&pause); err != nil {
				t.Fatal(err)
			}
			if pause > maxRetryPause.Seconds()+1 || pause < maxRetryPause.Seconds()-5 {
				t.Errorf("pause after 25 failures = %.0f s", pause)
			}
			if st, at := eventState(t, pool, 1); st != "retry" || at != 25 {
				t.Errorf("head after 25 failures: %s/%d", st, at)
			}
			for _, id := range []int64{2, 3} {
				if _, at := eventState(t, pool, id); at != 0 {
					t.Errorf("blocked event %d spent %d attempts", id, at)
				}
			}
		}
	}
	if fmt.Sprint(published) != "[1 2 3]" {
		t.Fatalf("published %v", published)
	}
}

// Событие, которое Kafka не примет никогда, уступает дорогу остальным.
func TestRejectedEventDoesNotBlockItsKey(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	addEvents(t, pool, "t.topic", "user-1", 2)
	events, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(events) != 2 {
		t.Fatal(events, err)
	}
	publishBatch(ctx, pool, events, "test", each(func(e commonkafka.Outgoing) error {
		if e.EventID == "1" {
			return kafkago.MessageSizeTooLarge
		}
		return nil
	}))
	if st, _ := eventState(t, pool, 1); st != "failed" {
		t.Errorf("rejected event is %s", st)
	}
	if st, _ := eventState(t, pool, 2); st != "published" {
		t.Errorf("next event is %s", st)
	}
	var copies int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM failed_messages`).Scan(&copies); err != nil || copies != 1 {
		t.Errorf("failed_messages = %d (%v)", copies, err)
	}
}

// Новое событие не обгоняет более раннее событие того же ключа, которое ждёт
// повтора или прямо сейчас публикуется другим сервисом.
func TestLaterEventWaitsForEarlierOne(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	addEvents(t, pool, "t.topic", "user-1", 1)
	first, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatal(first, err)
	}
	addEvents(t, pool, "t.topic", "user-1", 1)
	addEvents(t, pool, "t.topic", "user-2", 1)
	addEvents(t, pool, "other", "user-1", 1)

	got, err := LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, e := range got {
		ids = append(ids, e.ID)
	}
	if fmt.Sprint(ids) != "[3 4]" {
		t.Fatalf("while event 1 is being published: claimed %v, want events of other keys only", ids)
	}
	if _, err := MarkRetry(ctx, pool, first[0], "kafka down"); err != nil {
		t.Fatal(err)
	}
	if got, err = LockPendingWithLease(ctx, pool, 10, time.Minute); err != nil || len(got) != 0 {
		t.Fatalf("while event 1 waits for a retry: claimed %v (%v)", got, err)
	}
	makeDue(t, pool)
	got, err = LockPendingWithLease(ctx, pool, 10, time.Minute)
	if err != nil || len(got) != 2 || got[0].ID != 1 || got[1].ID != 2 {
		t.Fatalf("after the retry is due: %v (%v)", got, err)
	}
}

// Шесть публикаторов (по числу сервисов) разбирают общую очередь, часть
// публикаций падает — внутри каждого ключа порядок обязан сохраниться.
func TestConcurrentPublishersKeepOrderPerKey(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	const keys, perKey = 12, 40
	for n := range perKey {
		for k := range keys {
			addEvents(t, pool, "t.topic", fmt.Sprintf("user-%d", k), 1)
		}
		_ = n
	}
	pause := retryPause
	retryPause = func(int) time.Duration { return 3 * time.Millisecond }
	t.Cleanup(func() { retryPause = pause })
	var (
		mu  sync.Mutex
		log = map[string][]int{}
		wg  sync.WaitGroup
	)
	deadline := time.Now().Add(90 * time.Second)
	for p := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rnd := rand.New(rand.NewPCG(uint64(p), 7))
			for time.Now().Before(deadline) {
				events, err := LockPendingWithLease(ctx, pool, 9, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(events) == 0 {
					var left int
					if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_outbox WHERE status <> 'published'`).Scan(&left); err != nil {
						t.Error(err)
						return
					}
					if left == 0 {
						return
					}
					time.Sleep(2 * time.Millisecond)
					continue
				}
				publishBatch(ctx, pool, events, "test", func(_ context.Context, msgs []commonkafka.Outgoing) []error {
					errs := make([]error, len(msgs))
					bad := map[string]bool{}
					for i, m := range msgs {
						// Запись в партицию — всё или ничего: после первой
						// неудачи не записаны и следующие события ключа.
						if bad[m.Key] || rnd.IntN(5) == 0 {
							bad[m.Key] = true
							errs[i] = errors.New("write failed")
							continue
						}
						id, _ := strconv.Atoi(m.EventID)
						mu.Lock()
						log[m.Key] = append(log[m.Key], id)
						mu.Unlock()
					}
					return errs
				})
			}
		}()
	}
	wg.Wait()
	for k := range keys {
		got := log[fmt.Sprintf("user-%d", k)]
		if len(got) != perKey {
			t.Errorf("user-%d: published %d of %d", k, len(got), perKey)
		}
		if !slices.IsSorted(got) {
			t.Errorf("user-%d: published out of order: %v", k, got)
		}
	}
}

// Остановка сервиса не прерывает начатую запись, а то, что записать не
// удалось, возвращает в очередь сразу.
func TestShutdownReleasesClaimedEvents(t *testing.T) {
	pool := setupPostgres(t)
	addEvents(t, pool, "t.topic", "k", 3)
	ctx, cancel := context.WithCancel(context.Background())
	events, err := LockPendingWithLease(ctx, pool, 10, time.Hour)
	if err != nil || len(events) != 3 {
		t.Fatal(events, err)
	}
	publishBatch(ctx, pool, events, "test", func(c context.Context, msgs []commonkafka.Outgoing) []error {
		cancel()
		if c.Err() != nil {
			t.Error("запись прервана остановкой сервиса")
		}
		errs := make([]error, len(msgs))
		for i := range errs {
			errs[i] = io.ErrUnexpectedEOF
		}
		return errs
	})
	for _, e := range events {
		st, at := eventState(t, pool, e.ID)
		if st == "processing" || at != 0 {
			t.Fatalf("event %d left %s/%d after shutdown", e.ID, st, at)
		}
	}
	again, err := LockPendingWithLease(context.Background(), pool, 10, time.Hour)
	if err != nil || len(again) != 3 {
		t.Fatalf("released events must be claimable immediately: %d %v", len(again), err)
	}
}
