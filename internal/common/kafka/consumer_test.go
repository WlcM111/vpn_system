package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	kafkago "github.com/segmentio/kafka-go"
)

// fakeReader отдаёт сообщения по порядку и запоминает коммиты. Когда
// сообщения кончились — отменяет контекст, как остановка сервиса.
type fakeReader struct {
	mu        sync.Mutex
	msgs      []kafkago.Message
	pos       int
	committed []int64
	cancel    context.CancelFunc
	// commitErrs — ошибки первых коммитов, по одной на вызов.
	commitErrs []error
}

func (f *fakeReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return kafkago.Message{}, ctx.Err()
	}
	if f.pos >= len(f.msgs) {
		f.cancel()
		return kafkago.Message{}, context.Canceled
	}
	m := f.msgs[f.pos]
	f.pos++
	return m, nil
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...kafkago.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.commitErrs) > 0 {
		err := f.commitErrs[0]
		f.commitErrs = f.commitErrs[1:]
		return err
	}
	for _, m := range msgs {
		f.committed = append(f.committed, m.Offset)
	}
	return nil
}

func fastRetries(t *testing.T) {
	t.Helper()
	oldBackoff, oldOutage, oldWait, oldCommit := retryBackoff, outageBackoff, dltRetryWait, commitRetryWait
	retryBackoff = func(int) time.Duration { return time.Millisecond }
	outageBackoff = func(int) time.Duration { return time.Millisecond }
	dltRetryWait, commitRetryWait = time.Millisecond, time.Millisecond
	t.Cleanup(func() {
		retryBackoff, outageBackoff, dltRetryWait, commitRetryWait = oldBackoff, oldOutage, oldWait, oldCommit
	})
}

func twoMessages() []kafkago.Message {
	now := time.Now()
	return []kafkago.Message{
		{Topic: "billing.events", Key: []byte("1"), Offset: 10, Time: now},
		{Topic: "billing.events", Key: []byte("1"), Offset: 11, Time: now.Add(time.Millisecond)},
	}
}

// Упавшее сообщение повторяется на месте и коммитится раньше следующего.
func TestConsumerRetriesSameMessageInPlace(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	var calls []int64
	fails := 3
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		calls = append(calls, m.Offset)
		if m.Offset == 10 && fails > 0 {
			fails--
			return errors.New("transient")
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{10, 10, 10, 10, 11}; !equal(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	if !equal(r.committed, []int64{10, 11}) {
		t.Fatalf("committed = %v", r.committed)
	}
}

// D9: пока DLT недоступен, следующее сообщение не читается и не коммитится —
// иначе упавшее сообщение терялось бы.
func TestConsumerDoesNotSkipWhenDLTUnavailable(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	dltCalls := 0
	var handled []int64
	done := make(chan error, 1)
	go func() {
		done <- runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
			handled = append(handled, m.Offset)
			if m.Offset == 10 {
				return errors.New("poison")
			}
			return nil
		}, func(context.Context, Message, error) error {
			dltCalls++
			if dltCalls == 50 {
				cancel() // остановка сервиса, DLT так и не стал доступен
			}
			return errors.New("kafka down")
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("consumer did not stop")
	}
	for _, off := range handled {
		if off == 11 {
			t.Fatal("next message processed while the failed one was not in DLT")
		}
	}
	if len(r.committed) != 0 {
		t.Fatalf("committed %v while DLT was unavailable", r.committed)
	}
}

// Сообщение, исчерпавшее попытки, коммитится только после успешной
// публикации в DLT; следующее обрабатывается после этого.
func TestConsumerCommitsAfterDLTSucceeds(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	dltCalls := 0
	var handled []int64
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		handled = append(handled, m.Offset)
		if m.Offset == 10 {
			return errors.New("poison")
		}
		return nil
	}, func(context.Context, Message, error) error {
		dltCalls++
		if dltCalls < 3 {
			return errors.New("kafka down")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if dltCalls != 3 || !equal(r.committed, []int64{10, 11}) || handled[len(handled)-1] != 11 {
		t.Fatalf("dlt=%d committed=%v handled=%v", dltCalls, r.committed, handled)
	}
	var poison int
	for _, h := range handled {
		if h == 10 {
			poison++
		}
	}
	if poison != 20 {
		t.Fatalf("poison message attempts = %d, want 20", poison)
	}
}

// Алерт KafkaMessageInDLT смотрит на прирост счётчика, поэтому ряд обязан
// появиться с нулём до первого сообщения в DLT.
func TestDLTSeriesStartsAtZero(t *testing.T) {
	const topic = "dlt.series.test"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := NewReader([]string{"127.0.0.1:1"}, topic, "test")
	defer func() { _ = reader.Close() }()
	noop := func(context.Context, Message) error { return nil }
	if err := RunConsumerWithDLT(ctx, reader, "test", noop, &Producer{}, topic+".dlt"); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(commonmetrics.KafkaConsumedTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["topic"] == topic && labels["status"] == "dlt" {
				if v := m.GetCounter().GetValue(); v != 0 {
					t.Fatalf("dlt = %v, want 0", v)
				}
				return
			}
		}
	}
	t.Fatal("no dlt series before the first message")
}

func equal(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Ошибка коммита (перезапуск Kafka, перебалансировка группы) не завершает
// чтение: раньше горутина выходила навсегда, и партиция стояла до перезапуска
// сервиса.
func TestConsumerSurvivesCommitErrors(t *testing.T) {
	fastRetries(t)
	lost := errors.New("coordinator is not available")
	for name, fails := range map[string]int{"коммит удался с третьей попытки": 2, "коммит не удался вовсе": commitAttempts} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			r := &fakeReader{msgs: twoMessages(), cancel: cancel}
			for range fails {
				r.commitErrs = append(r.commitErrs, lost)
			}
			var handled []int64
			if err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
				handled = append(handled, m.Offset)
				return nil
			}, nil); err != nil {
				t.Fatal(err)
			}
			if !equal(handled, []int64{10, 11}) {
				t.Fatalf("handled %v, want both messages", handled)
			}
			if last := r.committed[len(r.committed)-1]; last != 11 {
				t.Fatalf("committed %v", r.committed)
			}
		})
	}
}

// Пока база недоступна, сообщение ждёт — сколько бы это ни длилось. Раньше
// через 77 секунд простоя PostgreSQL оплаты уходили в DLT.
func TestConsumerWaitsForDatabase(t *testing.T) {
	fastRetries(t)
	outages := []error{
		fmt.Errorf("begin tx: %w", &pgconn.PgError{Code: "57P03", Message: "the database system is starting up"}),
		fmt.Errorf("begin tx: %w", &pgconn.PgError{Code: "53300", Message: "sorry, too many clients already"}),
		fmt.Errorf("query: %w", &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}),
		fmt.Errorf("query: %w", io.ErrUnexpectedEOF),
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	calls := 0
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		if m.Offset != 10 || calls >= 300 {
			return nil
		}
		calls++
		return outages[calls%len(outages)]
	}, func(context.Context, Message, error) error {
		t.Error("message was sent to DLT during a database outage")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 300 || !equal(r.committed, []int64{10, 11}) {
		t.Fatalf("calls=%d committed=%v", calls, r.committed)
	}
}

func TestIsOutage(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "57P01"}, true},
		{&pgconn.PgError{Code: "08006"}, true},
		{&pgconn.PgError{Code: "57014"}, false}, // запрос отменён по времени
		{&pgconn.PgError{Code: "23505"}, false},
		{&pgconn.PgError{Code: "40P01"}, false},
		// Сеть до платёжной системы — не повод держать всю партицию.
		{&url.Error{Op: "Post", URL: "https://api.yookassa.ru", Err: &net.OpError{Op: "dial", Err: errors.New("refused")}}, false},
		{errors.New("bad plan"), false},
		{context.DeadlineExceeded, false},
	} {
		if got := isOutage(fmt.Errorf("handle: %w", c.err)); got != c.want {
			t.Errorf("isOutage(%v) = %v", c.err, got)
		}
	}
}

// Непонятное сообщение сохраняется в DLT и только потом считается прочитанным.
func TestSkippedMessageIsKeptUntilDLTAcceptsIt(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	tries := 0
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		if m.Offset == 10 {
			return ErrSkip
		}
		return nil
	}, func(context.Context, Message, error) error {
		if tries++; tries < 4 {
			if len(r.committed) != 0 {
				t.Error("offset committed before the message was saved")
			}
			return errors.New("kafka down")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if tries != 4 || !equal(r.committed, []int64{10, 11}) {
		t.Fatalf("tries=%d committed=%v", tries, r.committed)
	}
}

// Получатель недоступен (Telegram просит подождать): сообщение ждёт столько,
// сколько нужно, попытки не тратит и в DLT не попадает.
func TestPostponedMessageWaitsAndIsNotLost(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	calls, started := 0, time.Now()
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		if m.Offset != 10 || calls >= 3*maxAttempts {
			return nil
		}
		if calls++; calls == 1 {
			return fmt.Errorf("send: %w", Postpone(errors.New("too many requests"), 150*time.Millisecond))
		}
		return Postpone(errors.New("no connection"), 0)
	}, func(context.Context, Message, error) error {
		t.Error("postponed message was sent to DLT")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 3*maxAttempts || !equal(r.committed, []int64{10, 11}) || time.Since(started) < 150*time.Millisecond {
		t.Fatalf("calls=%d committed=%v in %s", calls, r.committed, time.Since(started))
	}
}

// Сообщение, которое не примут никогда, уходит в DLT с первой попытки.
func TestRejectedMessageGoesToDLTAtOnce(t *testing.T) {
	fastRetries(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: cancel}
	calls, dlt := 0, []int64{}
	err := runConsumer(ctx, r, "test", func(_ context.Context, m Message) error {
		if m.Offset != 10 {
			return nil
		}
		calls++
		return Reject(errors.New("can't parse entities"))
	}, func(_ context.Context, m Message, _ error) error {
		dlt = append(dlt, m.Offset)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !equal(dlt, []int64{10}) || !equal(r.committed, []int64{10, 11}) {
		t.Fatalf("calls=%d dlt=%v committed=%v", calls, dlt, r.committed)
	}
}

// Остановка сервиса не обрывает начатое сообщение: оно обработано и отмечено,
// следующее не читается.
func TestShutdownFinishesStartedMessage(t *testing.T) {
	fastRetries(t)
	ctx, stop := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: stop}
	var calls []int64
	if err := runConsumer(ctx, r, "test", func(work context.Context, m Message) error {
		calls = append(calls, m.Offset)
		stop()
		time.Sleep(20 * time.Millisecond)
		return work.Err()
	}, nil); err != nil {
		t.Fatal(err)
	}
	if !equal(calls, []int64{10}) || !equal(r.committed, []int64{10}) {
		t.Fatalf("calls = %v, committed = %v", calls, r.committed)
	}
}

// Но и не ждёт бесконечно: через drainTimeout обработка прерывается, а сообщение
// остаётся непрочитанным.
func TestShutdownDoesNotWaitForever(t *testing.T) {
	fastRetries(t)
	old := drainTimeout
	drainTimeout = 30 * time.Millisecond
	t.Cleanup(func() { drainTimeout = old })
	ctx, stop := context.WithCancel(context.Background())
	r := &fakeReader{msgs: twoMessages(), cancel: stop}
	start := time.Now()
	calls := 0
	if err := runConsumer(ctx, r, "test", func(work context.Context, _ Message) error {
		calls++
		stop()
		<-work.Done()
		return work.Err()
	}, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(r.committed) != 0 || time.Since(start) > 2*time.Second {
		t.Fatalf("calls = %d, committed = %v, %v", calls, r.committed, time.Since(start))
	}
}
