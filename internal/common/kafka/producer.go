package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

var ErrDisabled = errors.New("kafka producer disabled")

type Producer struct {
	mu      sync.Mutex
	brokers []string
	writer  *kafkago.Writer
	enabled bool
	// closed — Close уже вызван: Reset не должен воскрешать writer, а
	// публикация после остановки возвращает ErrDisabled.
	closed bool
}

// Пределы одной публикации. Попыток и времени у writer меньше, чем ждёт
// вызывающий: тогда к моменту возврата известно, записано сообщение или нет, и
// «отложенная» копия не догонит более новые события того же ключа.
const (
	writeAttempts  = 3
	writeTimeout   = 5 * time.Second
	publishTimeout = 20 * time.Second

	// batchMaxBytes — предел одной записи в партицию: чуть меньше
	// message.max.bytes брокера по умолчанию (1 МБ).
	batchMaxBytes = 1_000_000
	// batchMaxMessages с запасом больше порции outbox: сообщения одного ключа
	// уходят одной записью — либо все, либо ни одного.
	batchMaxMessages = 2000
)

func newWriter(addr net.Addr) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:                   addr,
		Balancer:               &kafkago.Hash{},
		RequiredAcks:           kafkago.RequireAll,
		BatchTimeout:           10 * time.Millisecond,
		BatchSize:              batchMaxMessages,
		BatchBytes:             batchMaxBytes,
		MaxAttempts:            writeAttempts,
		WriteTimeout:           writeTimeout,
		ReadTimeout:            writeTimeout,
		WriteBackoffMax:        500 * time.Millisecond,
		AllowAutoTopicCreation: false,
		// Общий транспорт процесса (TLS, если настроен): свой транспорт на
		// каждый writer оставлял бы пул соединений после пересоздания.
		Transport: TransportFromEnv(),
	}
}

func NewProducer(brokers []string) *Producer {
	if len(brokers) == 0 {
		slog.Warn("kafka producer disabled: no brokers provided")
		return &Producer{enabled: false}
	}

	cp := append([]string(nil), brokers...)
	return &Producer{
		enabled: true,
		brokers: cp,
		writer:  newWriter(kafkago.TCP(cp...)),
	}
}

func (p *Producer) Close() error {
	p.mu.Lock()
	w := p.writer
	p.writer = nil
	p.closed = true
	p.mu.Unlock()
	if !p.enabled || w == nil {
		return nil
	}
	return w.Close()
}

// Reset пересоздаёт внутренний writer с теми же брокерами. Нужен, когда writer
// «залип» на устаревшем соединении (после рестарта Kafka/центра) и каждая запись
// упирается в таймаут: новый writer начинает с чистого состояния (очереди
// партиций, незавершённые батчи), а соединения и метаданные брокеров kafka-go
// переустанавливает сам. Безопасен при конкурентной публикации; после Close
// ничего не делает.
func (p *Producer) Reset() {
	p.mu.Lock()
	if !p.enabled || p.closed {
		p.mu.Unlock()
		return
	}
	old := p.writer
	var addr net.Addr
	switch {
	case len(p.brokers) > 0:
		addr = kafkago.TCP(p.brokers...)
	case old != nil:
		addr = old.Addr
	default:
		// Писателя нет и брокеры неизвестны — пересоздавать нечего.
		p.mu.Unlock()
		return
	}
	p.writer = newWriter(addr)
	p.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

func (p *Producer) currentWriter() *kafkago.Writer {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.enabled || p.closed {
		return nil
	}
	return p.writer
}

func (p *Producer) PublishJSON(ctx context.Context, topic, key string, v any) error {
	w := p.currentWriter()
	if w == nil {
		return ErrDisabled
	}
	if topic == "" {
		return fmt.Errorf("empty kafka topic")
	}

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, publishTimeout)
		defer cancel()
	}

	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal kafka json: %w", err)
	}

	start := time.Now()
	err = w.WriteMessages(ctx, kafkago.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
		Time:  time.Now().UTC(),
	})
	if err != nil {
		slog.Error("kafka publish failed", "topic", topic, "key", key, "duration", time.Since(start), "err", err)
		return err
	}
	slog.Debug("kafka publish ok", "topic", topic, "key", key, "duration", time.Since(start))
	return nil
}

// EventIDHeader — номер события outbox. Повторная публикация того же события
// (публикатор упал между записью в Kafka и отметкой в базе) получает другой
// offset, но тот же номер: по нему потребитель узнаёт повтор.
const EventIDHeader = "x-event-id"

// EventID возвращает номер события outbox; пусто — сообщение отправлено мимо
// него (агент узла, прямая команда).
func EventID(msg Message) string {
	for _, h := range msg.Headers {
		if h.Key == EventIDHeader {
			return string(h.Value)
		}
	}
	return ""
}

// Outgoing — сообщение пакетной публикации.
type Outgoing struct {
	Topic   string
	Key     string
	Value   []byte
	EventID string
}

// PublishBatch записывает сообщения одним пакетом: для каждой партиции — одна
// запись на диск брокера вместо одной на сообщение. Возвращает ошибку каждого
// сообщения (nil — записано). Порядок сообщений одного ключа сохраняется.
func (p *Producer) PublishBatch(ctx context.Context, msgs []Outgoing) []error {
	errs := make([]error, len(msgs))
	if len(msgs) == 0 {
		return errs
	}
	w := p.currentWriter()
	if w == nil {
		for i := range errs {
			errs[i] = ErrDisabled
		}
		return errs
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()

	now := time.Now().UTC()
	batch := make([]kafkago.Message, 0, len(msgs))
	index := make([]int, 0, len(msgs))
	for i, m := range msgs {
		// Слишком большое сообщение writer отвергает вместе со всем пакетом:
		// остальные из-за него ждать не должны.
		if len(m.Key)+len(m.Value)+len(m.EventID)+256 > batchMaxBytes {
			errs[i] = kafkago.MessageSizeTooLarge
			continue
		}
		msg := kafkago.Message{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value, Time: now}
		if m.EventID != "" {
			msg.Headers = []kafkago.Header{{Key: EventIDHeader, Value: []byte(m.EventID)}}
		}
		batch = append(batch, msg)
		index = append(index, i)
	}
	if len(batch) == 0 {
		return errs
	}
	err := w.WriteMessages(ctx, batch...)
	if err == nil {
		return errs
	}
	slog.Error("kafka batch publish failed", "messages", len(batch), "duration", time.Since(now), "err", err)
	var each kafkago.WriteErrors
	known := errors.As(err, &each) && len(each) == len(batch)
	var rejected []int
	for n, i := range index {
		errs[i] = err
		if known {
			errs[i] = each[n]
		}
		if IsPermanent(errs[i]) {
			rejected = append(rejected, n)
		}
	}
	// Брокер отверг запись целиком. Чтобы не списать соседей негодного
	// сообщения, они отправляются по одному, в том же порядке.
	if len(rejected) > 1 {
		for _, n := range rejected {
			errs[index[n]] = w.WriteMessages(ctx, batch[n])
		}
	}
	return errs
}

// IsPermanent — брокер не примет это сообщение никогда: повторять бесполезно.
func IsPermanent(err error) bool {
	var tooLarge kafkago.MessageTooLargeError
	return errors.As(err, &tooLarge) ||
		errors.Is(err, kafkago.MessageSizeTooLarge) ||
		errors.Is(err, kafkago.InvalidMessage) ||
		errors.Is(err, kafkago.InvalidMessageSize)
}
