package outbox

import (
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"

	kafkago "github.com/segmentio/kafka-go"
)

func TestMessageID(t *testing.T) {
	at := time.UnixMilli(1_798_600_000_123)
	msg := commonkafka.Message{Topic: "subscription.events", Key: []byte("42"), Partition: 3, Offset: 17, Time: at}
	withID := msg
	withID.Headers = []kafkago.Header{{Key: commonkafka.EventIDHeader, Value: []byte("9001")}}

	for _, c := range []struct {
		name                       string
		msg                        commonkafka.Message
		command, payment, order, w string
	}{
		{"команда", withID, "c1", "p1", "o1", "c1"},
		{"оплата", withID, "", "p1", "o1", "p1:t"},
		{"заказ", withID, "", "", "o1", "o1:t"},
		{"событие outbox", withID, "", "", "", "event:9001"},
		{"место в Kafka", msg, "", "", "", "subscription.events:42:3:17:1798600000123"},
	} {
		if got := MessageID(c.msg, c.command, c.payment, c.order, "t"); got != c.w {
			t.Errorf("%s: %q, want %q", c.name, got, c.w)
		}
	}

	// Kafka создана заново: offset тот же, событие другое.
	later := msg
	later.Time = at.Add(48 * time.Hour)
	if MessageID(msg, "", "", "", "t") == MessageID(later, "", "", "", "t") {
		t.Error("events with the same offset from different logs must differ")
	}
}
