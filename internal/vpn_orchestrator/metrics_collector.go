package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	commonmetrics "vpn-platform/internal/common/metrics"

	"github.com/jackc/pgx/v5/pgxpool"
	kafkago "github.com/segmentio/kafka-go"
)

// MetricsCollector периодически читает агрегаты из БД (и лаг из Kafka) и
// выставляет их как Prometheus gauge. Запускается фоном из main оркестратора.
type MetricsCollector struct {
	pool          *pgxpool.Pool
	interval      time.Duration // лёгкие метрики
	heavyInterval time.Duration // тяжёлые агрегаты (COUNT(*))
	heartbeatTTL  time.Duration

	kafkaBrokers []string
	lagTargets   []lagTarget
	// onlineNodes — узлы на связи по последнему сбору: очередь команд каждого
	// из них входит в сбор отставания (см. collectKafkaLag).
	onlineNodes []string

	// backupDir — каталог резервных копий (см. backup_age.go); backupProblem —
	// последняя ошибка проверки, чтобы не повторять её в журнале каждую минуту.
	backupDir     string
	backupProblem string
}

// Параметры TCP-проверки VPN-портов нод в collectNodes: таймаут одной
// попытки и число нод, проверяемых одновременно.
const (
	nodeProbeTimeout     = 1500 * time.Millisecond
	nodeProbeParallelism = 16
)

// lagTarget — группа потребителей и топик, за отставанием которых следим.
type lagTarget struct {
	group string
	topic string
}

// nodeAgentGroupPrefix — агент узла читает vpn.commands группой
// vpn-node-agent-<node_id>.
const nodeAgentGroupPrefix = "vpn-node-agent-"

var errNoPartitions = errors.New("topic has no partitions")

func NewMetricsCollector(pool *pgxpool.Pool, interval, heavyInterval, heartbeatTTL time.Duration, kafkaBrokers []string) *MetricsCollector {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	if heavyInterval <= 0 {
		heavyInterval = 60 * time.Second
	}
	if heartbeatTTL <= 0 {
		heartbeatTTL = 90 * time.Second
	}
	return &MetricsCollector{
		pool:          pool,
		interval:      interval,
		heavyInterval: heavyInterval,
		heartbeatTTL:  heartbeatTTL,
		kafkaBrokers:  kafkaBrokers,
		lagTargets: []lagTarget{
			{"vpn-orchestrator-service", commonkafka.TopicSubscriptionEvents},
			{"vpn-orchestrator-service", commonkafka.TopicVPNEvents},
			{"billing-service", commonkafka.TopicBillingCommands},
			{"billing-service", commonkafka.TopicSubscriptionEvents},
			{"user-subscription-service", commonkafka.TopicSubscriptionCommands},
			{"user-subscription-service", commonkafka.TopicBillingEvents},
			{"crypto-billing-service", commonkafka.TopicCryptoCommands},
			{"tg-bot-gateway", commonkafka.TopicTgNotifications},
		},
	}
}

func (c *MetricsCollector) Run(ctx context.Context) {
	c.collectLight(ctx)
	c.collectHeavy(ctx)

	lightTicker := time.NewTicker(c.interval)
	defer lightTicker.Stop()
	heavyTicker := time.NewTicker(c.heavyInterval)
	defer heavyTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-lightTicker.C:
			c.collectLight(ctx)
		case <-heavyTicker.C:
			c.collectHeavy(ctx)
		}
	}
}

func (c *MetricsCollector) collectLight(ctx context.Context) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := c.collectNodes(cctx); err != nil {
		slog.Error("[metrics] collect nodes failed", "err", err)
	}
	if err := c.collectPoolItems(cctx); err != nil {
		slog.Error("[metrics] collect pool items failed", "err", err)
	}
	if err := c.collectOutboxDepth(cctx); err != nil {
		slog.Warn("[metrics] collect outbox depth failed", "err", err)
	}
	if err := c.collectPostgresHealth(cctx); err != nil {
		slog.Warn("[metrics] collect postgres health failed", "err", err)
	}
	if err := c.collectKafkaLag(cctx); err != nil {
		slog.Warn("[metrics] collect kafka lag failed", "err", err)
	}

	commonmetrics.MetricsCollectorLastRun.Set(float64(time.Now().Unix()))
}

func (c *MetricsCollector) collectHeavy(ctx context.Context) {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	if err := c.collectSubscriptions(cctx); err != nil {
		slog.Error("[metrics] collect subscriptions failed", "err", err)
	}
	if err := c.collectSegments(cctx); err != nil {
		slog.Error("[metrics] collect segments failed", "err", err)
	}
	if err := c.collectOverdueSubscriptions(cctx); err != nil {
		slog.Error("[metrics] collect overdue subscriptions failed", "err", err)
	}
	if err := c.collectCryptoInvoices(cctx); err != nil {
		slog.Warn("[metrics] collect crypto invoices failed", "err", err)
	}
	if err := c.collectCryptoRevenue(cctx); err != nil {
		slog.Warn("[metrics] collect crypto revenue failed", "err", err)
	}
	if err := c.collectRenewedThisMonth(cctx); err != nil {
		slog.Warn("[metrics] collect renewed this month failed", "err", err)
	}
	c.collectBackupAge()
}

// collectSegments раскладывает пользователей по тому, на каком основании у них
// есть доступ. Статуса подписки для этого мало: бонусная кампания и реферальная
// награда продлевают пробный период, оставляя статус «trial», а человеку без
// оплат дают статус «active», — и панель показывала бонус как пробные и платные
// подписки. Поэтому пробный период считается идущим по журналу начислений, а
// платящий — по оплатам (тем же, что в scripts/bonus_campaign.sh).
func (c *MetricsCollector) collectSegments(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		WITH payers AS (
			SELECT telegram_id FROM subscription_grants WHERE source = 'paid'
			UNION SELECT telegram_id FROM payments WHERE status = 'succeeded' AND checkout_type = 'subscription_purchase'
			UNION SELECT telegram_id FROM crypto_invoices WHERE status = 'paid'
		)
		SELECT segment, count(*)
		FROM (
			SELECT
				CASE
					WHEN us.status = 'none' THEN 'never_started'
					WHEN us.status = 'expired' AND p.telegram_id IS NOT NULL THEN 'churned_paid'
					WHEN us.status = 'expired' THEN 'churned_trial'
					WHEN COALESCE(CASE WHEN us.status = 'grace' THEN us.grace_until ELSE us.expires_at END, '-infinity') <= now()
					     THEN CASE WHEN us.status = 'trial' THEN 'pending_revoke_trial' ELSE 'pending_revoke_paid' END
					WHEN us.status = 'trial' AND NOT EXISTS (
						SELECT 1 FROM subscription_grants g
						WHERE g.telegram_id = us.telegram_id AND g.source = 'trial' AND g.effective_until <= now()
					) THEN CASE WHEN p.telegram_id IS NOT NULL THEN 'trial_after_paid' ELSE 'trial_new' END
					WHEN p.telegram_id IS NOT NULL THEN 'paid_active'
					ELSE 'bonus'
				END AS segment
			FROM user_subscriptions us
			LEFT JOIN payers p ON p.telegram_id = us.telegram_id
		) t
		GROUP BY segment
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	found := make(map[string]float64)
	for rows.Next() {
		var segment string
		var cnt float64
		if err := rows.Scan(&segment, &cnt); err != nil {
			return err
		}
		found[segment] = cnt
	}
	if err := rows.Err(); err != nil {
		return err
	}

	pendingTrial, pendingPaid := found["pending_revoke_trial"], found["pending_revoke_paid"]
	for segment, cnt := range map[string]float64{
		"never_started":    found["never_started"],
		"trial_new":        found["trial_new"],
		"trial_after_paid": found["trial_after_paid"],
		"bonus":            found["bonus"],
		"paid_active":      found["paid_active"],
		"churned_trial":    found["churned_trial"],
		"churned_paid":     found["churned_paid"],
		"pending_revoke":   pendingTrial + pendingPaid,
	} {
		commonmetrics.SubscriptionsBySegment.WithLabelValues(segment).Set(cnt)
	}

	trialActive := found["trial_new"] + found["trial_after_paid"]
	for _, l := range []struct {
		kind, lifecycle string
		value           float64
	}{
		{"trial", "active", trialActive},
		{"trial", "expired", pendingTrial},
		{"trial", "total", trialActive + pendingTrial},
		{"trial", "churned", found["churned_trial"]},
		{"bonus", "active", found["bonus"]},
		{"paid", "active", found["paid_active"]},
		{"paid", "expired", pendingPaid},
		{"paid", "total", found["paid_active"] + pendingPaid},
		{"paid", "churned", found["churned_paid"]},
	} {
		commonmetrics.SubscriptionsByLifecycle.WithLabelValues(l.kind, l.lifecycle).Set(l.value)
	}
	return nil
}

// collectOverdueSubscriptions считает подписки, которые давно закончились, но
// не закрыты: обычно sweep-воркер закрывает их через 15–20 минут после
// окончания, а с автопродлением — через 7 дней (его ведёт биллинг). Ненулевое
// значение означает, что люди пользуются VPN без права на доступ.
func (c *MetricsCollector) collectOverdueSubscriptions(ctx context.Context) error {
	var overdue float64
	if err := c.pool.QueryRow(ctx, `
		SELECT count(*)
		FROM user_subscriptions
		WHERE (
		        status IN ('trial', 'active')
		        AND expires_at <= now() - CASE WHEN auto_renew_enabled THEN interval '8 days' ELSE interval '1 hour' END
		      )
		   OR (status = 'grace' AND grace_until <= now() - interval '1 hour')
	`).Scan(&overdue); err != nil {
		return err
	}
	commonmetrics.SubscriptionsOverdue.Set(overdue)
	return nil
}

func (c *MetricsCollector) collectRenewedThisMonth(ctx context.Context) error {
	var renewed float64
	err := c.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT telegram_id
			FROM payments
			WHERE status = 'succeeded'
			  AND created_at >= date_trunc('month', now())
			UNION
			SELECT telegram_id
			FROM crypto_invoices
			WHERE status = 'paid'
			  AND COALESCE(paid_at, created_at) >= date_trunc('month', now())
		) AS renewed_users
	`).Scan(&renewed)
	if err != nil {
		return err
	}
	commonmetrics.SubscriptionsRenewedThisMonth.Set(renewed)
	return nil
}

func (c *MetricsCollector) collectSubscriptions(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		SELECT status, COUNT(*) FROM user_subscriptions GROUP BY status
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	known := []string{"none", "trial", "active", "grace", "expired"}
	for _, s := range known {
		commonmetrics.SubscriptionsByStatus.WithLabelValues(s).Set(0)
	}

	for rows.Next() {
		var status string
		var cnt float64
		if err := rows.Scan(&status, &cnt); err != nil {
			return err
		}
		commonmetrics.SubscriptionsByStatus.WithLabelValues(status).Set(cnt)
	}
	return rows.Err()
}

// collectNodes — нагрузка, вместимость, живость нод (с различением «заблокировано»
// и «упало») + агрегаты пула.
//
// Порядок: сначала строки читаются из БД целиком (соединение пула не держится
// на время сетевых проверок), затем TCP-пробы всех включённых нод идут
// параллельно, и только после этого gauge сбрасываются и выставляются заново.
// Последовательные пробы внутри открытого курсора укладывались бы в общий
// 10-секундный дедлайн сбора лишь при паре нод: на заблокированных нодах
// каждая попытка ждёт таймаут, дедлайн истекал, оставшиеся ноды получали
// ложное «недоступен», а следующие метрики (пул, outbox, Postgres, лаг Kafka)
// не собирались.
func (c *MetricsCollector) collectNodes(ctx context.Context) error {
	probeTargets := make(map[string][]string)
	if rRows, rErr := c.pool.Query(ctx, `
		SELECT COALESCE(server_key, ''), address, port
		FROM vpn_reality_endpoints
		WHERE enabled = true AND server_key IS NOT NULL AND server_key <> ''
	`); rErr == nil {
		for rRows.Next() {
			var sk, addr string
			var port int
			if scanErr := rRows.Scan(&sk, &addr, &port); scanErr == nil {
				if hp := formatHostPort(addr, port, 8443); hp != "" {
					probeTargets[sk] = append(probeTargets[sk], hp)
				}
			}
		}
		rRows.Close()
	} else {
		slog.Warn("[metrics] load reality endpoints for node probes failed", "err", rErr)
	}

	if xRows, xErr := c.pool.Query(ctx, `
		SELECT COALESCE(server_key, ''), address, port
		FROM vpn_xhttp_endpoints
		WHERE enabled = true AND server_key IS NOT NULL AND server_key <> ''
	`); xErr == nil {
		for xRows.Next() {
			var sk, addr string
			var port int
			if scanErr := xRows.Scan(&sk, &addr, &port); scanErr == nil {
				if hp := formatHostPort(addr, port, 443); hp != "" {
					probeTargets[sk] = append(probeTargets[sk], hp)
				}
			}
		}
		xRows.Close()
	} else {
		slog.Warn("[metrics] load xhttp endpoints for node probes failed", "err", xErr)
	}

	type nodeRow struct {
		serverKey, nodeID          string
		country, title             string
		enabled                    bool
		maxUsers, activeUsers      int
		lastHB                     *time.Time
		onlineUsers, bandwidthMbps int
		uplinkBps, downlinkBps     int64
		publicHost                 string
		port                       int

		probeChecked, probeAlive bool
	}

	rows, err := c.pool.Query(ctx, `
		SELECT s.server_key, s.node_id, s.country_code, s.title, s.enabled,
			s.max_users,
			COALESCE(a.active_users, 0) AS active_users,
			s.last_heartbeat_at,
			s.online_users, s.uplink_bps, s.downlink_bps, s.bandwidth_mbps,
			s.public_host, s.port
		FROM vpn_servers s
		LEFT JOIN (
			SELECT server_key, COUNT(DISTINCT telegram_id) AS active_users
			FROM vpn_device_credentials
			WHERE enabled = true
			GROUP BY server_key
		) a ON a.server_key = s.server_key
	`)
	if err != nil {
		return err
	}
	var nodes []nodeRow
	for rows.Next() {
		var n nodeRow
		if err := rows.Scan(&n.serverKey, &n.nodeID, &n.country, &n.title, &n.enabled, &n.maxUsers, &n.activeUsers, &n.lastHB,
			&n.onlineUsers, &n.uplinkBps, &n.downlinkBps, &n.bandwidthMbps, &n.publicHost, &n.port); err != nil {
			rows.Close()
			return err
		}
		nodes = append(nodes, n)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	// TCP-проверка VPN-портов (Reality, XHTTP и основной публичный адрес) всех
	// включённых нод — параллельно, не больше nodeProbeParallelism за раз.
	probeAt := time.Now().UTC()
	sem := make(chan struct{}, nodeProbeParallelism)
	var wg sync.WaitGroup
	for i := range nodes {
		n := &nodes[i]
		if !n.enabled {
			continue
		}
		targets := append([]string(nil), probeTargets[n.serverKey]...)
		if hp := formatHostPort(n.publicHost, n.port, 443); hp != "" {
			targets = append(targets, hp)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			n.probeChecked, n.probeAlive = ProbeTCPTargets(ctx, targets, nodeProbeTimeout)
		}()
	}
	wg.Wait()

	commonmetrics.NodeActiveUsers.Reset()
	commonmetrics.NodeMaxUsers.Reset()
	commonmetrics.NodeLoadPercent.Reset()
	commonmetrics.NodeUp.Reset()
	commonmetrics.NodeBlocked.Reset()
	commonmetrics.NodeProbeUp.Reset()
	commonmetrics.NodeHealthState.Reset()
	commonmetrics.NodeHeartbeatAgeSeconds.Reset()
	commonmetrics.NodeTrafficBps.Reset()
	commonmetrics.NodeOnlineUsers.Reset()
	commonmetrics.NodeBandwidthPercent.Reset()
	commonmetrics.NodeBandwidthConfigured.Reset()
	commonmetrics.NodeBandwidthMbps.Reset()

	var (
		totalEnabled, totalDisabled, totalAlive, totalStale, totalBlocked, totalDown int
		capacityTotal, activeTotal                                                   float64
	)
	now := time.Now()
	c.onlineNodes = c.onlineNodes[:0]

	for _, n := range nodes {
		if !n.enabled {
			totalDisabled++
			continue
		}

		lbl := []string{n.serverKey, n.country, n.title}

		commonmetrics.NodeOnlineUsers.WithLabelValues(lbl...).Set(float64(n.onlineUsers))
		commonmetrics.NodeTrafficBps.WithLabelValues(n.serverKey, n.country, n.title, "uplink").Set(float64(n.uplinkBps))
		commonmetrics.NodeTrafficBps.WithLabelValues(n.serverKey, n.country, n.title, "downlink").Set(float64(n.downlinkBps))

		bwPct := 0.0
		configured := 0.0
		if n.bandwidthMbps > 0 {
			bwPct = bandwidthShare(n.uplinkBps, n.downlinkBps, n.bandwidthMbps) * 100.0
			configured = 1.0
		}
		commonmetrics.NodeBandwidthPercent.WithLabelValues(lbl...).Set(bwPct)
		commonmetrics.NodeBandwidthConfigured.WithLabelValues(lbl...).Set(configured)
		commonmetrics.NodeBandwidthMbps.WithLabelValues(lbl...).Set(float64(n.bandwidthMbps))

		commonmetrics.NodeActiveUsers.WithLabelValues(lbl...).Set(float64(n.activeUsers))
		commonmetrics.NodeMaxUsers.WithLabelValues(lbl...).Set(float64(n.maxUsers))

		loadPct := 0.0
		if n.maxUsers > 0 {
			loadPct = float64(n.activeUsers) / float64(n.maxUsers) * 100.0
		}
		commonmetrics.NodeLoadPercent.WithLabelValues(lbl...).Set(loadPct)

		// 1. Проверка свежести Kafka-heartbeat
		hbAlive := false
		if n.lastHB != nil {
			age := now.Sub(*n.lastHB)
			commonmetrics.NodeHeartbeatAgeSeconds.WithLabelValues(lbl...).Set(age.Seconds())
			if age <= c.heartbeatTTL {
				hbAlive = true
				if n.nodeID != "" {
					c.onlineNodes = append(c.onlineNodes, n.nodeID)
				}
			}
		} else {
			commonmetrics.NodeHeartbeatAgeSeconds.WithLabelValues(lbl...).Set(-1)
		}

		// 2. Результат TCP-проверки VPN-портов ноды (см. выше)
		if n.probeChecked {
			RecordNodeProbe(n.serverKey, n.probeAlive, probeAt)
		}

		state, isUp, isBlocked := ClassifyNodeHealth(hbAlive, n.probeChecked, n.probeAlive)

		if isUp {
			commonmetrics.NodeUp.WithLabelValues(lbl...).Set(1)
		} else {
			commonmetrics.NodeUp.WithLabelValues(lbl...).Set(0)
		}
		if isBlocked {
			commonmetrics.NodeBlocked.WithLabelValues(lbl...).Set(1)
		} else {
			commonmetrics.NodeBlocked.WithLabelValues(lbl...).Set(0)
		}
		if n.probeAlive {
			commonmetrics.NodeProbeUp.WithLabelValues(lbl...).Set(1)
		} else {
			commonmetrics.NodeProbeUp.WithLabelValues(lbl...).Set(0)
		}
		for _, st := range allNodeHealthStates {
			val := 0.0
			if st == state {
				val = 1.0
			}
			commonmetrics.NodeHealthState.WithLabelValues(n.serverKey, n.country, n.title, string(st)).Set(val)
		}

		totalEnabled++
		capacityTotal += float64(n.maxUsers)
		activeTotal += float64(n.activeUsers)
		if isUp {
			totalAlive++
		} else {
			totalStale++
			totalDown++
		}
		if isBlocked {
			totalBlocked++
		}
	}

	commonmetrics.NodesCount.WithLabelValues("enabled").Set(float64(totalEnabled))
	commonmetrics.NodesCount.WithLabelValues("disabled").Set(float64(totalDisabled))
	commonmetrics.NodesCount.WithLabelValues("alive").Set(float64(totalAlive))
	commonmetrics.NodesCount.WithLabelValues("stale").Set(float64(totalStale))
	commonmetrics.NodesCount.WithLabelValues("blocked").Set(float64(totalBlocked))
	commonmetrics.NodesCount.WithLabelValues("down").Set(float64(totalDown))
	commonmetrics.PoolCapacityTotal.Set(capacityTotal)
	commonmetrics.PoolActiveTotal.Set(activeTotal)

	return nil
}

func (c *MetricsCollector) collectPoolItems(ctx context.Context) error {
	var enabledCnt, disabledCnt float64
	err := c.pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE enabled),
			COUNT(*) FILTER (WHERE NOT enabled)
		FROM vpn_pool_items
	`).Scan(&enabledCnt, &disabledCnt)
	if err != nil {
		return err
	}
	commonmetrics.PoolItemsCount.WithLabelValues("enabled").Set(enabledCnt)
	commonmetrics.PoolItemsCount.WithLabelValues("disabled").Set(disabledCnt)
	return nil
}

func (c *MetricsCollector) collectCryptoInvoices(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		SELECT status, COUNT(*) FROM crypto_invoices GROUP BY status
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	commonmetrics.CryptoInvoicesByStatus.Reset()
	for rows.Next() {
		var status string
		var cnt float64
		if err := rows.Scan(&status, &cnt); err != nil {
			return err
		}
		commonmetrics.CryptoInvoicesByStatus.WithLabelValues(status).Set(cnt)
	}
	return rows.Err()
}

func (c *MetricsCollector) collectCryptoRevenue(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		SELECT asset, COALESCE(SUM(amount_value::numeric), 0), COUNT(*)
		FROM crypto_invoices
		WHERE status = 'paid'
		GROUP BY asset
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	commonmetrics.CryptoRevenueTotal.Reset()
	var paidTotal float64
	for rows.Next() {
		var asset string
		var sum, cnt float64
		if err := rows.Scan(&asset, &sum, &cnt); err != nil {
			return err
		}
		commonmetrics.CryptoRevenueTotal.WithLabelValues(asset).Set(sum)
		paidTotal += cnt
	}
	commonmetrics.CryptoPaidCount.Set(paidTotal)
	return rows.Err()
}

// outboxDepthQuery считает только события, которые ещё не опубликованы.
//
// Каждый статус берётся своим подзапросом: так Postgres читает маленькие
// частичные индексы (pending/retry, processing, failed). Прежний
// GROUP BY status по всей таблице каждые 15 секунд полностью перечитывал
// историю опубликованного за неделю — это была самая тяжёлая операция базы.
const outboxDepthQuery = `
	SELECT
		(SELECT count(*) FROM event_outbox WHERE status = 'pending'),
		(SELECT count(*) FROM event_outbox WHERE status = 'retry'),
		(SELECT count(*) FROM event_outbox WHERE status = 'processing'),
		(SELECT count(*) FROM event_outbox WHERE status = 'failed'),
		COALESCE(EXTRACT(EPOCH FROM now() - (
			SELECT min(created_at) FROM event_outbox WHERE status IN ('pending', 'retry', 'processing'))), 0)::float8
`

func (c *MetricsCollector) collectOutboxDepth(ctx context.Context) error {
	var pending, retry, processing, failed, oldest float64
	if err := c.pool.QueryRow(ctx, outboxDepthQuery).Scan(&pending, &retry, &processing, &failed, &oldest); err != nil {
		return err
	}
	commonmetrics.OutboxOldestAge.Set(oldest)
	commonmetrics.OutboxDepth.WithLabelValues("pending").Set(pending)
	commonmetrics.OutboxDepth.WithLabelValues("retry").Set(retry)
	commonmetrics.OutboxDepth.WithLabelValues("processing").Set(processing)
	commonmetrics.OutboxDepth.WithLabelValues("failed").Set(failed)
	commonmetrics.OutboxFailedTotal.Set(failed)
	return nil
}

func (c *MetricsCollector) collectPostgresHealth(ctx context.Context) error {
	var lockWaits float64
	if err := c.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'
	`).Scan(&lockWaits); err != nil {
		return err
	}
	commonmetrics.PostgresLockWaits.Set(lockWaits)

	stat := c.pool.Stat()
	commonmetrics.PostgresConnectionsInUse.Set(float64(stat.AcquiredConns()))
	return nil
}

// collectKafkaLag выставляет отставание групп потребителей — на нём держатся
// алерты KafkaConsumerLagHigh и KafkaConsumerLagStuck. Кроме сервисов Центра
// сюда входят узлы на связи: пока команда стоит в очереди узла, отозванный ключ
// работает, а новый — ещё нет. Об узлах без связи сообщают алерты NodeDown и
// NodeBlocked, их очередь не считается.
func (c *MetricsCollector) collectKafkaLag(ctx context.Context) error {
	if len(c.kafkaBrokers) == 0 {
		return nil
	}
	client := &kafkago.Client{
		Addr:      kafkago.TCP(c.kafkaBrokers...),
		Transport: commonkafka.TransportFromEnv(),
	}

	targets := append([]lagTarget(nil), c.lagTargets...)
	for _, nodeID := range c.onlineNodes {
		targets = append(targets, lagTarget{nodeAgentGroupPrefix + nodeID, commonkafka.TopicVPNCommands})
	}

	var errs []error
	lags := make(map[lagTarget]map[int]int64, len(targets))
	for _, t := range targets {
		lag, err := fetchConsumerLag(ctx, client, t)
		if err != nil {
			errs = append(errs, fmt.Errorf("group %s topic %s: %w", t.group, t.topic, err))
			continue
		}
		lags[t] = lag
	}

	commonmetrics.KafkaConsumerLag.Reset()
	for t, lag := range lags {
		for partition, l := range lag {
			commonmetrics.KafkaConsumerLag.WithLabelValues(t.topic, t.group, strconv.Itoa(partition)).Set(float64(l))
		}
	}
	return errors.Join(errs...)
}

// fetchConsumerLag считает отставание группы по партициям топика: последний
// offset партиции минус закоммиченный группой.
//
// Партиции перечисляются явно: на запрос offset'ов с пустым списком партиций
// брокер отвечает пустым списком, а не «всеми», — из-за этого метрики раньше не
// было вообще, и оба алерта молчали. Если группа в партиции ещё ничего не
// закоммитила, отсчёт идёт от начала партиции: оттуда консьюмер и начнёт читать.
func fetchConsumerLag(ctx context.Context, client *kafkago.Client, t lagTarget) (map[int]int64, error) {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	meta, err := client.Metadata(cctx, &kafkago.MetadataRequest{Topics: []string{t.topic}})
	if err != nil {
		return nil, err
	}
	var partitions []int
	for _, topic := range meta.Topics {
		if topic.Name != t.topic {
			continue
		}
		if topic.Error != nil {
			return nil, topic.Error
		}
		for _, p := range topic.Partitions {
			partitions = append(partitions, p.ID)
		}
	}
	if len(partitions) == 0 {
		return nil, errNoPartitions
	}

	fetched, err := client.OffsetFetch(cctx, &kafkago.OffsetFetchRequest{
		GroupID: t.group,
		Topics:  map[string][]int{t.topic: partitions},
	})
	if err != nil {
		return nil, err
	}
	if fetched.Error != nil {
		return nil, fetched.Error
	}
	from := make(map[int]int64, len(partitions))
	requests := make([]kafkago.OffsetRequest, 0, len(partitions))
	for _, p := range fetched.Topics[t.topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("committed offset of partition %d: %w", p.Partition, p.Error)
		}
		from[p.Partition] = p.CommittedOffset
		requests = append(requests, kafkago.LastOffsetOf(p.Partition))
		if p.CommittedOffset < 0 {
			requests = append(requests, kafkago.FirstOffsetOf(p.Partition))
		}
	}

	listed, err := client.ListOffsets(cctx, &kafkago.ListOffsetsRequest{
		Topics: map[string][]kafkago.OffsetRequest{t.topic: requests},
	})
	if err != nil {
		return nil, err
	}
	lag := make(map[int]int64, len(partitions))
	for _, p := range listed.Topics[t.topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("last offset of partition %d: %w", p.Partition, p.Error)
		}
		start := from[p.Partition]
		if start < 0 {
			start = p.FirstOffset
		}
		lag[p.Partition] = max(p.LastOffset-start, 0)
	}
	return lag, nil
}
