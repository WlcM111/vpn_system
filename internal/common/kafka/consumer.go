package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/jackc/pgx/v5/pgconn"
	kafkago "github.com/segmentio/kafka-go"
)

type Message = kafkago.Message

type Handler func(ctx context.Context, msg Message) error

var ErrSkip = errors.New("kafka: skip message")

// postponed — см. Postpone.
type postponed struct {
	error
	wait time.Duration
}

func (p *postponed) Unwrap() error { return p.error }

// Postpone откладывает сообщение: недоступен тот, кому оно предназначено, а само
// оно ни при чём. Попытка не засчитывается и в DLT сообщение не уходит; повтор —
// не раньше чем через wait.
func Postpone(err error, wait time.Duration) error { return &postponed{err, wait} }

// rejected — см. Reject.
type rejected struct{ error }

func (r *rejected) Unwrap() error { return r.error }

// Reject отправляет сообщение в DLT сразу: повтор ничего не изменит, а ждать его
// пришлось бы всем следующим.
func Reject(err error) error { return &rejected{err} }

// envInt читает целочисленную env-переменную с фолбэком.
func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func NewReader(brokers []string, topic, groupID string) *kafkago.Reader {
	if len(brokers) == 0 {
		slog.Warn("kafka consumer disabled: no brokers provided", "topic", topic, "group_id", groupID)
		return nil
	}

	// S11: размеры фетча настраиваются через env. Под высокой нагрузкой
	// увеличение MinBytes делает чтение батчевее (меньше round-trip'ов к брокеру).
	minBytes := envInt("KAFKA_FETCH_MIN_BYTES", 1)
	maxBytes := envInt("KAFKA_FETCH_MAX_BYTES", 10e6)
	maxWaitMs := envInt("KAFKA_FETCH_MAX_WAIT_MS", 500)

	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		Dialer:         DialerFromEnv(),
		MinBytes:       minBytes,
		MaxBytes:       maxBytes,
		MaxWait:        time.Duration(maxWaitMs) * time.Millisecond,
		CommitInterval: 0,
		StartOffset:    kafkago.FirstOffset,
	})
}

// RunConsumerPool запускает N горутин-воркеров, каждая со своим Reader в одной
// consumer group. Kafka автоматически распределит партиции топика между
// воркерами (и между репликами сервиса). Это горизонтальный параллелизм
// обработки в пределах одного процесса (S1).
//
//	newReader — фабрика Reader'ов (каждый воркер получает свой, т.к. Reader
//	            не предназначен для конкурентного использования).
//	workers   — число воркеров. Имеет смысл не больше числа партиций топика
//	            (лишние будут простаивать). При workers<=1 запускается один воркер.
//
// Блокирующая: возвращает управление, когда все воркеры завершились (отмена ctx).
func RunConsumerPool(
	ctx context.Context,
	newReader func() *kafkago.Reader,
	workers int,
	serviceName string,
	handle Handler,
	dltProducer *Producer,
	dltTopic string,
) error {
	if workers <= 0 {
		workers = 1
	}
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		reader := newReader()
		if reader == nil {
			continue
		}
		wg.Add(1)
		go func(rd *kafkago.Reader) {
			defer wg.Done()
			if err := RunConsumerWithDLT(ctx, rd, serviceName, handle, dltProducer, dltTopic); err != nil {
				slog.Error("kafka consumer worker stopped", "service", serviceName, "err", err)
			}
		}(reader)
	}
	wg.Wait()
	return nil
}

// messageReader — то, что консьюмеру нужно от kafka-go Reader. Выделено,
// чтобы цикл обработки можно было проверить тестом без брокера.
type messageReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
}

// maxAttempts — после стольких неудач сообщение уходит в DLT. Сбои самой базы
// сюда не входят (см. isOutage). maxTimeouts — то же для обработки, которая не
// укладывается в отведённое время: под нагрузкой это проходит само, поэтому
// попыток больше.
const (
	maxAttempts = 20
	maxTimeouts = 60
)

// retryBackoff — пауза перед повтором того же сообщения; outageBackoff — пауза,
// пока недоступна база; dltRetryWait — пауза перед повтором публикации в DLT;
// commitRetryWait — перед повтором коммита. Переменные (а не константы) — для
// тестов.
var (
	retryBackoff = func(attempt int) time.Duration {
		return time.Duration(min(attempt, 10)) * 500 * time.Millisecond
	}
	outageBackoff = func(attempt int) time.Duration {
		return min(time.Duration(attempt)*time.Second, 15*time.Second)
	}
	dltRetryWait    = 5 * time.Second
	commitRetryWait = time.Second
	// drainTimeout — сколько при остановке сервиса отводится на уже начатое
	// сообщение. Docker завершает контейнер через 10 секунд после сигнала.
	drainTimeout = 5 * time.Second
)

// commitAttempts — сколько раз подряд повторять коммит, прежде чем читать
// дальше без него.
const commitAttempts = 5

// RunConsumerWithDLT читает сообщения до отмены контекста и закрывает reader:
// так он сразу выходит из группы, и его партиции достаются другому процессу без
// ожидания (см. background.Group).
func RunConsumerWithDLT(ctx context.Context, reader *kafkago.Reader, serviceName string, handle Handler, dltProducer *Producer, dltTopic string) error {
	if reader == nil {
		return nil
	}
	defer func() { _ = reader.Close() }()
	var dlt func(context.Context, Message, error) error
	if dltProducer != nil && dltTopic != "" {
		dlt = func(ctx context.Context, msg Message, cause error) error {
			return publishDLT(ctx, dltProducer, dltTopic, msg, serviceName, cause)
		}
		// Ряды «dlt» и «skip» заводятся сразу, с нуля: алерты KafkaMessageInDLT и
		// KafkaMessageSkipped смотрят на прирост счётчика, а появление ряда
		// приростом не считается — первое после запуска сервиса сообщение в DLT
		// осталось бы без алерта.
		commonmetrics.KafkaConsumedTotal.WithLabelValues(reader.Config().Topic, "dlt")
		commonmetrics.KafkaConsumedTotal.WithLabelValues(reader.Config().Topic, "skip")
	}
	return runConsumer(ctx, reader, serviceName, handle, dlt)
}

// publishDLTUntilDone публикует сообщение в DLT, повторяя до успеха (дефект
// D9). Раньше при ошибке публикации цикл делал continue: FetchMessage отдавал
// СЛЕДУЮЩЕЕ сообщение, его коммит сдвигал offset группы дальше упавшего, и
// упавшее сообщение терялось — ни в топике, ни в DLT. Теперь партиция ждёт,
// пока DLT станет доступен. false — контекст отменён (остановка сервиса):
// offset не закоммичен, сообщение придёт снова после рестарта.
func publishDLTUntilDone(ctx, work context.Context, dlt func(context.Context, Message, error) error, msg Message, serviceName string, cause error) bool {
	for {
		dltErr := dlt(work, msg, cause)
		if dltErr == nil {
			return true
		}
		slog.Error("failed to publish message to DLT, keeping offset uncommitted",
			"service", serviceName,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"key", string(msg.Key),
			"err", dltErr,
		)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(dltRetryWait):
		}
	}
}

// runConsumer обрабатывает сообщения партиции строго по порядку и завершается
// только с отменой контекста: остановившийся консьюмер снаружи не виден —
// сервис отвечает на проверки, а команды и оплаты стоят.
func runConsumer(ctx context.Context, reader messageReader, serviceName string, handle Handler, dlt func(context.Context, Message, error) error) error {
	if handle == nil {
		return errors.New("nil kafka handler")
	}
	work, cancel := drain(ctx)
	defer cancel()

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			// Транзиентная ошибка fetch (брокер недоступен, потеря координатора
			// группы, rebalance после рестарта центра). НЕ убиваем цикл — kafka-go
			// сам переустановит соединение при следующем FetchMessage. Небольшая
			// пауза, чтобы не крутить busy-loop, и продолжаем.
			slog.Warn("kafka fetch failed, will retry",
				"service", serviceName, "err", err)
			if !sleep(ctx, 2*time.Second) {
				return nil
			}
			continue
		}

		status, done := process(ctx, work, msg, serviceName, handle, dlt)
		if !done {
			return nil // остановка сервиса: offset не закоммичен, сообщение придёт снова
		}
		commonmetrics.KafkaConsumedTotal.WithLabelValues(msg.Topic, status).Inc()
		commitUntilDone(work, reader, msg, serviceName)
	}
}

// drain возвращает контекст для начатой работы. Остановка сервиса прерывает её
// не сразу, а через drainTimeout: сообщение, которое уже ушло в Telegram, но не
// отмечено обработанным, после запуска ушло бы ещё раз.
func drain(ctx context.Context) (context.Context, context.CancelFunc) {
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	limit := drainTimeout
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(limit, cancel) })
	return work, func() {
		stop()
		cancel()
	}
}

// process доводит одно сообщение до конца: до успеха, до пропуска или до DLT.
// done=false — сервис останавливается, и повторять уже некогда. work — контекст
// самой обработки, см. drain.
func process(ctx, work context.Context, msg Message, serviceName string, handle Handler, dlt func(context.Context, Message, error) error) (status string, done bool) {
	attemptKey := msg.Topic + ":" + string(msg.Key) + ":" + time.Unix(0, msg.Time.UnixNano()).UTC().Format(time.RFC3339Nano)
	outages, timeouts := 0, 0

	for {
		err := handle(work, msg)
		if err == nil {
			attemptStore.Reset(work, attemptKey)
			return "ok", true
		}
		if ctx.Err() != nil {
			return "", false
		}
		if errors.Is(err, ErrSkip) {
			// Сообщение, которое сервис не понимает, сохраняется в DLT: иначе
			// разобраться, что именно пропало, было бы не по чему.
			if dlt != nil && !publishDLTUntilDone(ctx, work, dlt, msg, serviceName, err) {
				return "", false
			}
			attemptStore.Reset(work, attemptKey)
			return "skip", true
		}
		var refused *rejected
		if errors.As(err, &refused) {
			slog.Error("kafka message rejected, retrying will not help",
				"service", serviceName, "topic", msg.Topic, "partition", msg.Partition,
				"offset", msg.Offset, "key", string(msg.Key), "err", err)
			if dlt != nil && !publishDLTUntilDone(ctx, work, dlt, msg, serviceName, err) {
				return "", false
			}
			attemptStore.Reset(work, attemptKey)
			return "dlt", true
		}

		// База недоступна: сообщение ни при чём, и откладывать его в DLT нельзя —
		// за время обычного перезапуска PostgreSQL туда ушли бы и оплаты.
		var later *postponed
		if errors.As(err, &later) || isOutage(err) {
			outages++
			wait := outageBackoff(outages)
			if later != nil {
				wait = max(wait, later.wait)
			}
			commonmetrics.KafkaConsumedTotal.WithLabelValues(msg.Topic, "outage").Inc()
			slog.Error("kafka message waits: the database or the recipient is unavailable",
				"service", serviceName, "topic", msg.Topic, "partition", msg.Partition,
				"offset", msg.Offset, "key", string(msg.Key), "waits", outages, "wait", wait.String(), "err", err)
			if !sleep(ctx, wait) {
				return "", false
			}
			continue
		}

		var attempt, limit int
		if errors.Is(err, context.DeadlineExceeded) {
			timeouts++
			attempt, limit = timeouts, maxTimeouts
		} else {
			// P2: персистентный счётчик — переживает рестарты, гарантирует
			// попадание отравленного сообщения в DLT даже при регулярных
			// перезапусках.
			attempt, limit = attemptStore.Inc(ctx, attemptKey), maxAttempts
		}
		slog.Error("kafka message handling failed",
			"service", serviceName,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"key", string(msg.Key),
			"attempt", attempt,
			"err", err,
		)
		if attempt >= limit {
			if dlt != nil && !publishDLTUntilDone(ctx, work, dlt, msg, serviceName, err) {
				return "", false
			}
			attemptStore.Reset(work, attemptKey)
			return "dlt", true
		}
		// Повтор ТОГО ЖЕ сообщения на месте.
		if !sleep(ctx, retryBackoff(attempt)) {
			return "", false
		}
	}
}

// commitUntilDone фиксирует offset. Ошибка коммита цикл чтения не прерывает:
// раньше после неё горутина завершалась навсегда, и партиция стояла до
// перезапуска сервиса. Не закоммиченное сообщение либо покроет следующий
// коммит, либо Kafka пришлёт его ещё раз — обработчики это выдерживают (inbox).
func commitUntilDone(ctx context.Context, reader messageReader, msg Message, serviceName string) {
	for attempt := 1; ; attempt++ {
		err := reader.CommitMessages(ctx, msg)
		if err == nil || ctx.Err() != nil {
			return
		}
		slog.Error("kafka commit failed",
			"service", serviceName, "topic", msg.Topic, "partition", msg.Partition,
			"offset", msg.Offset, "attempt", attempt, "err", err)
		commonmetrics.KafkaConsumedTotal.WithLabelValues(msg.Topic, "commit_error").Inc()
		if attempt >= commitAttempts || !sleep(ctx, commitRetryWait) {
			return
		}
	}
}

// sleep ждёт d; false — контекст отменён раньше.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// isOutage — ошибка вызвана недоступностью базы (нет соединения, сервер
// останавливается или запускается, кончились соединения или место), а не
// содержимым сообщения.
func isOutage(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if len(pgErr.Code) < 2 || pgErr.Code == "57014" { // отмена запроса по времени
			return false
		}
		switch pgErr.Code[:2] {
		case "08", "53", "57", "58":
			return true
		}
		return false
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	// HTTP-запрос к платёжной системе или Telegram: у них свои повторы, и
	// держать из-за них всю партицию нельзя.
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return false
	}
	// Соединение с базой оборвалось посреди запроса.
	var opErr *net.OpError
	return errors.As(err, &opErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}

func publishDLT(ctx context.Context, producer *Producer, topic string, msg Message, serviceName string, cause error) error {
	if producer == nil || topic == "" {
		return nil
	}
	payload := map[string]any{
		"service":    serviceName,
		"topic":      msg.Topic,
		"partition":  msg.Partition,
		"offset":     msg.Offset,
		"key":        string(msg.Key),
		"value":      string(msg.Value),
		"error":      cause.Error(),
		"created_at": time.Now().UTC(),
	}
	return producer.PublishJSON(ctx, topic, string(msg.Key), payload)
}
