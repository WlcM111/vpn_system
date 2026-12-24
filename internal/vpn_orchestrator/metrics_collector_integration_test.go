//go:build integration

package vpn_orchestrator

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/jackc/pgx/v5"
)

// Панель обязана различать пробный период, бонус и оплату: бонусная кампания
// продлевает пробный период, не меняя статуса «trial», а ушедшим без оплат даёт
// статус «active», и раньше бонус считался пробными и платными подписками.
func TestCollectSegmentsSeparatesTrialBonusAndPaid(t *testing.T) {
	ctx := context.Background()
	pool := startPlatformDB(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	const day = 24 * time.Hour
	user := func(tg int64, status string, left time.Duration) {
		t.Helper()
		exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, tg)
		exec(`INSERT INTO user_subscriptions (telegram_id, status, country_code, expires_at, grace_until)
		      VALUES ($1, $2, 'LT', $3, CASE WHEN $2 = 'grace' THEN now() + interval '2 days' END)`,
			tg, status, time.Now().UTC().Add(left))
	}
	grant := func(tg int64, source, key string, from, until time.Duration) {
		t.Helper()
		now := time.Now().UTC()
		exec(`INSERT INTO subscription_grants (telegram_id, source, business_key, duration_days, effective_from, effective_until)
		      VALUES ($1, $2, $3, 7, $4, $5)`, tg, source, key, now.Add(from), now.Add(until))
	}

	user(1, "trial", 5*day) // пробный идёт
	grant(1, "trial", "trial", -2*day, 5*day)
	user(2, "trial", 5*day) // пробный идёт, но журнала ещё не было
	user(3, "trial", 20*day)
	grant(3, "trial", "trial", -12*day, -5*day) // пробный кончился, продлён бонусом
	grant(3, "admin", "apology", -5*day, 25*day)
	user(4, "active", 20*day) // ушёл после пробного, вернулся на бонус
	grant(4, "trial", "trial", -60*day, -53*day)
	grant(4, "admin", "apology", -10*day, 20*day)
	user(5, "active", 20*day) // платил
	grant(5, "paid", "pay-5", -10*day, 20*day)
	user(6, "active", 20*day) // платил раньше, сейчас на бонусе
	exec(`INSERT INTO payments (order_id, telegram_id, plan_code, amount_value, currency, status, checkout_type, payment_id, idempotence_key)
	      VALUES ('o6', 6, 'monthly_30d', 89, 'RUB', 'succeeded', 'subscription_purchase', 'pay-6', 'k6')`)
	user(7, "grace", -day) // льготный период платящего
	grant(7, "paid", "pay-7", -31*day, -day)
	user(8, "expired", -30*day) // ушёл после пробного
	user(9, "expired", -30*day) // ушёл платящий
	grant(9, "paid", "pay-9", -60*day, -30*day)
	user(10, "none", 0)
	user(11, "trial", -10*time.Minute) // закончился, ждёт закрытия
	user(12, "active", -2*time.Hour)   // должен быть давно закрыт
	user(13, "active", -3*day)         // автопродление: ещё решает биллинг
	exec(`UPDATE user_subscriptions SET auto_renew_enabled = true WHERE telegram_id = 13`)

	c := NewMetricsCollector(pool, 0, 0, 90*time.Second, nil)
	if err := c.collectSegments(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.collectOverdueSubscriptions(ctx); err != nil {
		t.Fatal(err)
	}

	got := gatherNodeMetrics(t, commonmetrics.SubscriptionsBySegment, commonmetrics.SubscriptionsByLifecycle, commonmetrics.SubscriptionsOverdue)
	segments := map[string]float64{}
	for _, s := range got["vpn_platform_subscriptions_segment"] {
		segments[s.labels["segment"]] = s.value
	}
	if want := map[string]float64{
		"never_started": 1, "trial_new": 2, "trial_after_paid": 0, "bonus": 2, "paid_active": 3,
		"churned_trial": 1, "churned_paid": 1, "pending_revoke": 3,
	}; !reflect.DeepEqual(segments, want) {
		t.Fatalf("сегменты: %v\nожидалось: %v", segments, want)
	}
	lifecycle := map[string]float64{}
	for _, s := range got["vpn_platform_subscriptions_lifecycle_total"] {
		lifecycle[s.labels["kind"]+"/"+s.labels["lifecycle"]] = s.value
	}
	if want := map[string]float64{
		"trial/active": 2, "trial/expired": 1, "trial/total": 3, "trial/churned": 1,
		"bonus/active": 2,
		"paid/active":  3, "paid/expired": 2, "paid/total": 5, "paid/churned": 1,
	}; !reflect.DeepEqual(lifecycle, want) {
		t.Fatalf("жизненный цикл: %v\nожидалось: %v", lifecycle, want)
	}
	if v := got["vpn_platform_subscriptions_overdue"][0].value; v != 1 {
		t.Fatalf("незакрытых подписок %v, ожидалась 1", v)
	}
}

// Глубина очереди считается без чтения опубликованной истории.
func TestCollectOutboxDepth(t *testing.T) {
	ctx := context.Background()
	pool := startPlatformDB(t)
	if _, err := pool.Exec(ctx, `
		INSERT INTO event_outbox (aggregate_type, aggregate_id, topic, message_key, event_type, payload, status)
		SELECT 'a', '1', 'vpn.commands', 'n', 'e', '{}'::jsonb,
		       CASE WHEN g <= 2 THEN 'pending' WHEN g <= 5 THEN 'retry' WHEN g = 6 THEN 'processing' WHEN g <= 10 THEN 'failed' ELSE 'published' END
		FROM generate_series(1, 5000) g`); err != nil {
		t.Fatal(err)
	}
	c := NewMetricsCollector(pool, 0, 0, 90*time.Second, nil)
	if err := c.collectOutboxDepth(ctx); err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	all := gatherNodeMetrics(t, commonmetrics.OutboxDepth, commonmetrics.OutboxFailedTotal)
	for _, s := range all["vpn_platform_outbox_depth"] {
		got[s.labels["status"]] = s.value
	}
	if want := map[string]float64{"pending": 2, "retry": 3, "processing": 1, "failed": 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("очередь: %v, ожидалось %v", got, want)
	}
	if v := all["vpn_platform_outbox_failed_total"][0].value; v != 4 {
		t.Fatalf("failed_total = %v", v)
	}
	// Ни один подзапрос не читает таблицу целиком.
	if _, err := pool.Exec(ctx, `ANALYZE event_outbox`); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `EXPLAIN `+outboxDepthQuery)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if text := strings.Join(plan, "\n"); strings.Contains(text, "Seq Scan") {
		t.Fatalf("полное чтение таблицы:\n%s", text)
	}
}

// Предупреждение об устаревшей телеметрии CDN — только для узлов, где CDN
// выдаётся сейчас; строки квоты выведенных узлов остаются в базе навсегда.
func TestQuotaStalenessOnlyForNodesWithCDN(t *testing.T) {
	t.Setenv("CDN_CONFIG_ENABLED", "true")
	ctx := context.Background()
	pool := startPlatformDB(t)
	for _, sql := range []string{
		`INSERT INTO vpn_servers (server_key, node_id, country_code, title, public_host, enabled) VALUES
		 ('us-1', 'us-1', 'US', 'us', 'us.example', true), ('at-1', 'at-1', 'AT', 'at', 'at.example', true)`,
		`INSERT INTO vpn_cdn_endpoints (cdn_key, server_key, address) VALUES ('us-cdn', 'us-1', 'cdn.example')`,
		`INSERT INTO vpn_user_cdn_quota (telegram_id, node_id, period_key, limit_bytes, last_report_at)
		 SELECT 1, n, 'cal:2026-12', 100, now() - interval '3 hours' FROM unnest(ARRAY['us-1', 'at-1', 'retired-1']) n`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	svc := NewService(NewRepository(pool), nil, ServiceConfig{CDNQuota: CDNQuotaPolicy{Enabled: true, LimitBytes: 100, TelemetryStaleAfter: 45 * time.Minute}})
	svc.exportQuotaMetrics(ctx)
	got := map[string]float64{}
	for _, s := range gatherNodeMetrics(t, commonmetrics.CDNQuotaStaleRows)["vpn_platform_cdn_quota_stale_rows"] {
		got[s.labels["node_id"]] = s.value
	}
	if want := map[string]float64{"us-1": 1, "at-1": 0, "retired-1": 0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("устаревших строк: %v, ожидалось %v", got, want)
	}
}
