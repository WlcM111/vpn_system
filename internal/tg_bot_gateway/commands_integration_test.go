//go:build integration

package tg_bot_gateway

import (
	"context"
	"errors"
	"strings"
	"testing"

	"vpn-platform/internal/common/outbox"

	"github.com/jackc/pgx/v5"
)

// Kafka не отвечает: нажатие ждёт её в очереди, а приглашение друга не теряется.
// Раньше на первое бот отвечал отказом, а второе пропадало молча.
func TestCommandsSurviveAKafkaOutage(t *testing.T) {
	e := newDBEnv(t)
	e.pub.err = errors.New("connection refused")
	e.commandPublisher = outbox.NewCommands(e.pub, e.pool)

	e.say(9500, "friend", "/start ref_abcdefgh")
	e.say(9500, "friend", btnTrial)
	if text := e.ft.last(t).Params["text"]; !strings.Contains(text, "Запускаю пробный период") {
		t.Fatalf("answer to the trial button: %s", text)
	}
	e.say(9500, "friend", btnBuySubscription)
	e.say(9500, "friend", labelMonthly())
	e.say(9500, "friend", btnPayMethodPlatega)
	if text := e.ft.last(t).Params["text"]; !strings.Contains(text, "Готовлю ссылку на оплату") {
		t.Fatalf("answer to the payment button: %s", text)
	}

	rows, err := e.pool.Query(context.Background(), `
		SELECT topic || ' ' || message_key || ' ' || event_type || ' ' || (payload->>'command_id' <> '')::text
		FROM event_outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"subscription.commands 9500 subscription.referral_attribute true",
		"subscription.commands 9500 subscription.start_trial true",
		"billing.commands 9500 billing.create_subscription_checkout true",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("waiting commands:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
