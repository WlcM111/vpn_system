//go:build integration

package web_gateway

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Kafka не отвечает: сайт принимает нажатие, а команда выполняется, когда Kafka
// вернётся. Раньше человек ждал 14 секунд и видел «Сервис временно недоступен».
func TestCommandSurvivesAKafkaOutage(t *testing.T) {
	s := newStand(t)
	s.bus.err = errors.New("connection refused")
	s.app.publisher = outbox.NewCommands(s.bus, s.pool)
	b := s.browser()
	b.loginEmail("outage@example.com")

	cmd := b.must(b.post("/api/trial", map[string]any{}), 200)
	status := func() any { return b.must(b.get("/api/commands/"+cmd.str("id")), 200).body["done"] }
	if status() != false || b.access()["state"] != "none" {
		t.Fatal("the command ran without kafka")
	}

	s.bus.err = nil
	var raw []byte
	var key string
	if err := s.pool.QueryRow(context.Background(), `
		SELECT message_key, payload FROM event_outbox WHERE topic = $1
	`, commonkafka.TopicSubscriptionCommands).Scan(&key, &raw); err != nil {
		t.Fatal(err)
	}
	var waited kafkacontracts.StartTrialCommand
	if err := json.Unmarshal(raw, &waited); err != nil || waited.CommandID != cmd.str("id") {
		t.Fatalf("waiting command %s: %v", raw, err)
	}
	if err := s.bus.PublishJSON(context.Background(), commonkafka.TopicSubscriptionCommands, key, &waited); err != nil {
		t.Fatal(err)
	}
	if status() != true || b.access()["state"] != "trial" {
		t.Fatalf("done=%v access=%v", status(), b.access())
	}
}
