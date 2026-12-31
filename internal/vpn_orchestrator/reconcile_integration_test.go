//go:build integration

package vpn_orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	commonmetrics "vpn-platform/internal/common/metrics"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// ============================================================================
// Сверка узлов на настоящей базе. Узлы изображает fakeNode: он читает команды
// из outbox и ведёт себя как vpn-node-agent (ревизии, полный отзыв, списки
// ключей и heartbeat).
//
//   go test -tags=integration ./internal/vpn_orchestrator/ -run Reconcile
// ============================================================================

// startPlatformDB поднимает PostgreSQL со всеми миграциями проекта — в том же
// порядке, что контейнер migrate.
func startPlatformDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("vpn_test"), tcpostgres.WithUsername("vpn"), tcpostgres.WithPassword("vpn"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(90*time.Second)))
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, dir := range []string{"platform", "billing-service", "tg-bot-gateway",
		"user-subscription-service", "vpn-orchestrator-service", "crypto-billing-service", "web-gateway"} {
		files, err := filepath.Glob(filepath.Join("..", "..", "migrations", dir, "*.sql"))
		if err != nil {
			t.Fatal(err)
		}
		sort.Strings(files)
		for _, f := range files {
			sql, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, string(sql)); err != nil {
				t.Fatalf("apply %s/%s: %v", dir, filepath.Base(f), err)
			}
		}
	}
	return pool
}

// bench — стенд: сервис, база и узлы.
type bench struct {
	t     *testing.T
	ctx   context.Context
	pool  *pgxpool.Pool
	svc   *Service
	rec   *reconciler
	nodes map[string]*fakeNode
}

type fakeProfile struct {
	telegramID int64
	uuid       string
	rev        int64
	enabled    bool
	up, down   int64 // накопленный трафик ключа
}

// fakeNode повторяет поведение vpn-node-agent: state.json — это map
// (инбаунд, email) → профиль.
type fakeNode struct {
	nodeID   string
	profiles map[string]fakeProfile
	lastID   int64 // последняя прочитанная команда
	// missingInbounds — инбаунды, которых на узле нет: профиль пропускается,
	// команда считается успешной.
	missingInbounds map[string]bool
	syncs, revokes  int
	agent           string // версия агента из heartbeat
}

const (
	benchUS = "cas-main-1"
	benchAT = "cas-main-2"
)

func newBench(t *testing.T) *bench {
	t.Helper()
	for _, key := range []string{"CDN_CONFIG_ENABLED", "XHTTP_CONFIG_ENABLED", "REALITY_CONFIG_ENABLED", "HYSTERIA_CONFIG_ENABLED"} {
		t.Setenv(key, "true") // как в docker-compose
	}
	b := &bench{t: t, ctx: context.Background(), pool: startPlatformDB(t), nodes: map[string]*fakeNode{}}
	b.svc = NewService(NewRepository(b.pool), commonkafka.NewProducer([]string{"127.0.0.1:1"}), ServiceConfig{
		NodeHeartbeatTTL: 90 * time.Second, SoftOverflow: true, TrialServer: benchAT,
	})
	b.rec = newReconciler(b.svc, ReconcileConfig{Pace: time.Millisecond})
	for _, n := range []struct{ key, item, country string }{{benchUS, "cas-main", "CAS"}, {benchAT, "cas-main-2-main", "AT"}} {
		b.exec(`INSERT INTO vpn_servers (server_key, node_id, country_code, title, public_host, port, default_inbound_tag, enabled, max_users, last_heartbeat_at)
		        VALUES ($1, $1, 'CAS', $1, $1 || '.example', 8443, 'vless-reality-in', true, 1000, now())`, n.key)
		b.exec(`INSERT INTO vpn_pool_items (item_key, server_key, country_code, title, profile_type, enabled) VALUES ($1, $2, $3, $1, 'main', true)`, n.item, n.key, n.country)
		b.exec(`INSERT INTO vpn_reality_endpoints (reality_key, server_key, inbound_tag, address, port, server_name, public_key, short_id)
		        VALUES ($1 || '-reality', $1, 'vless-reality-in', $1 || '.example', 8443, 'site.example', 'pk', 'ab')`, n.key)
		b.exec(`INSERT INTO vpn_xhttp_endpoints (xhttp_key, server_key, inbound_tag, address, path) VALUES ($1 || '-xhttp', $1, 'vless-xhttp-in', $1 || '.example', '/p')`, n.key)
		b.exec(`INSERT INTO vpn_hysteria_endpoints (hysteria_key, server_key, address, inbound_tag) VALUES ($1 || '-hy', $1, $1 || '.example', 'hysteria-in')`, n.key)
		b.addNode(n.key)
	}
	return b
}

func (b *bench) addNode(nodeID string) *fakeNode {
	n := &fakeNode{nodeID: nodeID, profiles: map[string]fakeProfile{}, missingInbounds: map[string]bool{}}
	b.nodes[nodeID] = n
	return n
}

func (b *bench) exec(sql string, args ...any) {
	b.t.Helper()
	if _, err := b.pool.Exec(b.ctx, sql, args...); err != nil {
		b.t.Fatalf("%s: %v", sql, err)
	}
}

func (b *bench) count(sql string, args ...any) int {
	b.t.Helper()
	var n int
	if err := b.pool.QueryRow(b.ctx, sql, args...).Scan(&n); err != nil {
		b.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func (b *bench) inTx(fn func(tx pgx.Tx) error) {
	b.t.Helper()
	tx, err := b.pool.Begin(b.ctx)
	if err != nil {
		b.t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(b.ctx) }()
	if err := fn(tx); err != nil {
		b.t.Fatal(err)
	}
	if err := tx.Commit(b.ctx); err != nil {
		b.t.Fatal(err)
	}
}

// subscribe заводит подписку прямо в базе, минуя событие, и одно устройство,
// если у человека его ещё нет.
func (b *bench) subscribe(telegramID int64, status string, left time.Duration, rev int64) {
	b.t.Helper()
	b.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1) ON CONFLICT DO NOTHING`, telegramID)
	b.exec(`INSERT INTO accounts (account_id, telegram_id) VALUES ($1, $1) ON CONFLICT DO NOTHING`, telegramID)
	if b.count(`SELECT count(*) FROM subscription_devices WHERE account_id = $1`, telegramID) == 0 {
		b.addDevice(telegramID, 1)
	}
	b.exec(`
		INSERT INTO user_subscriptions (telegram_id, status, country_code, expires_at, access_rev, updated_at)
		VALUES ($1, $2, 'LT', $3, $4, now() - interval '1 hour')
		ON CONFLICT (telegram_id) DO UPDATE SET status = $2, expires_at = $3, access_rev = $4, updated_at = now() - interval '1 hour'`,
		telegramID, status, time.Now().UTC().Add(left).Truncate(time.Microsecond), rev)
}

// addDevice подключает человеку устройство с номером n; возвращает его id.
func (b *bench) addDevice(telegramID int64, n int) int64 {
	b.t.Helper()
	var id int64
	if err := b.pool.QueryRow(b.ctx, `
		INSERT INTO subscription_devices (account_id, hwid_hash, status, added_at, model)
		VALUES ($1, encode(sha256(convert_to($2, 'UTF8')), 'hex'), 'active', now(), $2) RETURNING id`,
		telegramID, fmt.Sprintf("Phone %d of %d", n, telegramID)).Scan(&id); err != nil {
		b.t.Fatal(err)
	}
	return id
}

// device — id первого устройства человека.
func (b *bench) device(telegramID int64) int64 {
	b.t.Helper()
	return int64(b.count(`SELECT id FROM subscription_devices WHERE account_id = $1 ORDER BY id LIMIT 1`, telegramID))
}

// deliver — узлы применяют накопившиеся команды и присылают подтверждения.
func (b *bench) deliver() {
	b.t.Helper()
	for _, n := range b.nodes {
		n.syncs, n.revokes = 0, 0
		rows, err := b.pool.Query(b.ctx, `
			SELECT id, event_type, payload FROM event_outbox
			WHERE topic = 'vpn.commands' AND message_key = $1 AND id > $2 ORDER BY id`, n.nodeID, n.lastID)
		if err != nil {
			b.t.Fatal(err)
		}
		type command struct {
			id      int64
			kind    string
			payload []byte
		}
		var cmds []command
		for rows.Next() {
			var c command
			if err := rows.Scan(&c.id, &c.kind, &c.payload); err != nil {
				b.t.Fatal(err)
			}
			cmds = append(cmds, c)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			b.t.Fatal(err)
		}
		for _, c := range cmds {
			n.lastID = c.id
			switch c.kind {
			case string(kafkacontracts.VPNCommandNodeSyncUser):
				n.syncs++
				var cmd kafkacontracts.NodeSyncUserCommand
				if err := json.Unmarshal(c.payload, &cmd); err != nil {
					b.t.Fatal(err)
				}
				n.applySync(&cmd)
				b.inTx(func(tx pgx.Tx) error {
					return b.svc.ApplyNodeUserSynced(b.ctx, tx, &kafkacontracts.VPNNodeUserSyncedEvent{
						Type: kafkacontracts.VPNEventNodeUserSynced, CommandID: cmd.CommandID, NodeID: n.nodeID,
						TelegramID: cmd.TelegramID, AccessRev: cmd.AccessRev, Success: true, CreatedAt: time.Now().UTC()})
				})
			case string(kafkacontracts.VPNCommandNodeRevokeUser):
				n.revokes++
				var cmd kafkacontracts.NodeRevokeUserCommand
				if err := json.Unmarshal(c.payload, &cmd); err != nil {
					b.t.Fatal(err)
				}
				n.applyRevoke(&cmd)
				b.inTx(func(tx pgx.Tx) error {
					return b.svc.ApplyNodeUserRevoked(b.ctx, tx, &kafkacontracts.VPNNodeUserRevokedEvent{
						Type: kafkacontracts.VPNEventNodeUserRevoked, CommandID: cmd.CommandID, NodeID: n.nodeID,
						TelegramID: cmd.TelegramID, AccessRev: cmd.AccessRev, Success: true, CreatedAt: time.Now().UTC()})
				})
			}
		}
	}
}

func (n *fakeNode) applySync(cmd *kafkacontracts.NodeSyncUserCommand) {
	for _, p := range cmd.Profiles {
		if have, ok := n.profiles[p.InboundTag+"|"+p.Email]; ok && have.rev > cmd.AccessRev {
			return
		}
	}
	for _, p := range cmd.Profiles {
		if n.missingInbounds[p.InboundTag] {
			continue
		}
		have := n.profiles[p.InboundTag+"|"+p.Email]
		have.telegramID, have.uuid, have.rev, have.enabled = cmd.TelegramID, p.VLESSUUID, cmd.AccessRev, true
		n.profiles[p.InboundTag+"|"+p.Email] = have
	}
}

// applyRevoke — как agent.revokeUser: перечисленные профили снимаются, чьими бы
// узел их ни считал, а без Scope — ещё и всё остальное, что записано за человеком.
func (n *fakeNode) applyRevoke(cmd *kafkacontracts.NodeRevokeUserCommand) {
	listed := map[string]bool{}
	for _, p := range cmd.Profiles {
		listed[p.InboundTag+"|"+p.Email] = true
	}
	onlyListed := cmd.Scope == kafkacontracts.RevokeScopeListedProfiles
	for key, have := range n.profiles {
		if have.telegramID == cmd.TelegramID && (!onlyListed || listed[key]) && have.rev > cmd.AccessRev {
			return
		}
	}
	for key, have := range n.profiles {
		if listed[key] || (!onlyListed && have.telegramID == cmd.TelegramID) {
			have.enabled, have.rev = false, cmd.AccessRev
			n.profiles[key] = have
		}
	}
}

// pruneDisabled — агент раз в сутки забывает выключенные профили.
func (n *fakeNode) pruneDisabled() {
	for key, p := range n.profiles {
		if !p.enabled {
			delete(n.profiles, key)
		}
	}
}

func (n *fakeNode) enabledProfiles() int {
	count := 0
	for _, p := range n.profiles {
		if p.enabled {
			count++
		}
	}
	return count
}

func (n *fakeNode) users() []int64 {
	set := map[int64]bool{}
	for _, p := range n.profiles {
		if p.enabled {
			set[p.telegramID] = true
		}
	}
	out := make([]int64, 0, len(set))
	for tg := range set {
		out = append(out, tg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// items — строки отчёта: по одной на email. Ключ в нескольких инбаундах узел
// присылает без тега.
func (n *fakeNode) items() []kafkacontracts.VPNNodeTrafficItem {
	index := map[string]int{}
	var items []kafkacontracts.VPNNodeTrafficItem
	keys := make([]string, 0, len(n.profiles))
	for key := range n.profiles {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		p := n.profiles[key]
		if !p.enabled {
			continue
		}
		inbound, email, _ := strings.Cut(key, "|")
		if i, ok := index[email]; ok {
			items[i].InboundTag = ""
			items[i].Uplink += p.up
			items[i].Downlink += p.down
			continue
		}
		index[email] = len(items)
		items = append(items, kafkacontracts.VPNNodeTrafficItem{
			TelegramID: p.telegramID, Email: email, InboundTag: inbound, Uplink: p.up, Downlink: p.down})
	}
	return items
}

// report — узлы присылают heartbeat и список ключей (как раз в минуту).
func (b *bench) report() {
	b.t.Helper()
	for _, n := range b.nodes {
		b.inTx(func(tx pgx.Tx) error {
			if err := b.svc.ApplyNodeHeartbeat(b.ctx, tx, &kafkacontracts.VPNNodeHeartbeatEvent{
				Type: kafkacontracts.VPNEventNodeHeartbeat, NodeID: n.nodeID, Online: true,
				AppliedUsers: n.enabledProfiles(), AgentVersion: n.agent, CreatedAt: time.Now().UTC()}); err != nil {
				return err
			}
			return b.svc.ApplyNodeTraffic(b.ctx, tx, &kafkacontracts.VPNNodeTrafficEvent{
				Type: kafkacontracts.VPNEventNodeTraffic, NodeID: n.nodeID, Items: n.items(), CreatedAt: time.Now().UTC()})
		})
	}
}

// age сдвигает историю в прошлое — как будто между проходами прошло d.
func (b *bench) age(d time.Duration) {
	b.t.Helper()
	b.exec(`UPDATE vpn_device_credentials
	        SET last_sent_at = last_sent_at - $1::interval, last_synced_at = last_synced_at - $1::interval`, d.String())
	b.exec(`UPDATE vpn_node_telemetry SET updated_at = updated_at - $1::interval, reported_at = reported_at - $1::interval`, d.String())
}

// tenMinutesLater — следующий проход: прошло 10 минут, узлы отчитались.
func (b *bench) tenMinutesLater() {
	b.t.Helper()
	b.age(10 * time.Minute)
	b.report()
}

// pass — проход сверки, затем узлы применяют команды.
func (b *bench) pass() reconcileResult {
	b.t.Helper()
	res := b.rec.reconcile(b.ctx)
	if res.Failed != 0 {
		b.t.Fatalf("ошибки в проходе: %+v", res)
	}
	b.deliver()
	return res
}

// settle доводит стенд до покоя: всё отправлено, подтверждено и видно в отчётах.
func (b *bench) settle() {
	b.t.Helper()
	b.pass()
	b.tenMinutesLater()
}

func (b *bench) wantIdle(when string) {
	b.t.Helper()
	if res := b.pass(); len(res.Sent) != 0 || res.Closed != 0 || res.Strays != 0 {
		b.t.Fatalf("%s: лишние команды: %+v", when, res)
	}
}

func sent(kv ...any) map[string]int {
	m := map[string]int{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1].(int)
	}
	return m
}

func TestReconcileSendsOnlyDifferences(t *testing.T) {
	b := newBench(t)
	// 30 платящих, 5 на бонусе после пробного (статус active), 5 пробных,
	// которым бонус продлил срок, и 10 обычных пробных.
	for tg := int64(1); tg <= 35; tg++ {
		b.subscribe(tg, "active", 20*24*time.Hour, 3)
	}
	for tg := int64(36); tg <= 50; tg++ {
		b.subscribe(tg, "trial", 5*24*time.Hour, 1)
	}

	// Первый проход отправляет каждого один раз: платным — оба узла, пробным —
	// только Австрия.
	res := b.pass()
	if !reflect.DeepEqual(res.Sent, sent(reasonCredentials, 35*2+15)) {
		t.Fatalf("первый проход: %+v", res.Sent)
	}
	if us, at := len(b.nodes[benchUS].users()), len(b.nodes[benchAT].users()); us != 35 || at != 50 {
		t.Fatalf("ключей на узлах: США %d, Австрия %d", us, at)
	}
	if got := b.nodes[benchAT].enabledProfiles(); got != 150 {
		t.Fatalf("профилей в Австрии %d, ожидалось 150 (по 3 на человека)", got)
	}

	// Дальше — тишина: и сразу, и через 10 минут, и через сутки без малого.
	b.wantIdle("сразу")
	for i := 0; i < 5; i++ {
		b.tenMinutesLater()
		b.wantIdle(fmt.Sprintf("проход %d", i+2))
	}

	// Прежнему агенту плановое обновление не отправляется: повтор ключа он
	// применяет с обрывом соединений человека.
	b.age(24 * time.Hour)
	for _, n := range b.nodes {
		n.agent = "vpn-node-agent/1.1.0"
	}
	b.report()
	b.wantIdle("сутки спустя, прежний агент")

	// Новому — раз в сутки, понемногу, а не все сразу.
	for _, n := range b.nodes {
		n.agent = "vpn-node-agent/1.2.0"
	}
	b.report()
	res = b.pass()
	if n := res.Sent[reasonRefresh]; len(res.Sent) != 1 || n == 0 || n > 2*b.rec.refreshLimit(50) {
		t.Fatalf("плановое обновление: %+v, лимит %d человек", res.Sent, b.rec.refreshLimit(50))
	}
}

// После обычных событий подписки сверке делать нечего: событие и сверка строят
// одну и ту же команду.
func TestReconcileAgreesWithSubscriptionEvents(t *testing.T) {
	b := newBench(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	until := now.Add(7 * 24 * time.Hour)
	graceUntil := now.Add(48 * time.Hour)

	b.subscribe(1, "trial", 0, 1)
	b.subscribe(2, "active", 0, 4)
	b.subscribe(3, "active", 0, 2)
	b.exec(`UPDATE user_subscriptions SET expires_at = $1`, until)
	b.subscribe(4, "grace", -time.Hour, 6)
	b.exec(`UPDATE user_subscriptions SET grace_until = $1 WHERE telegram_id = 4`, graceUntil)

	b.inTx(func(tx pgx.Tx) error {
		if err := b.svc.ApplyTrialStarted(b.ctx, tx, &kafkacontracts.SubscriptionTrialStartedEvent{TelegramID: 1, TrialUntil: until, AccessRev: 1}); err != nil {
			return err
		}
		if err := b.svc.ApplyActivated(b.ctx, tx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: 2, ActiveUntil: until, ActivatedAt: now, AccessRev: 4}); err != nil {
			return err
		}
		if err := b.svc.ApplyActivated(b.ctx, tx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: 3, ActiveUntil: until, ActivatedAt: now, AccessRev: 2}); err != nil {
			return err
		}
		return b.svc.ApplyActivated(b.ctx, tx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: 4, ActiveUntil: now, ActivatedAt: now, AccessRev: 5})
	})
	b.inTx(func(tx pgx.Tx) error {
		// Отмена автопродления: доступ до конца оплаченного срока.
		if err := b.svc.ApplyCanceled(b.ctx, tx, &kafkacontracts.SubscriptionCanceledEvent{TelegramID: 3, CanceledAt: now, AccessUntil: &until, CancelAtPeriodEnd: true, AccessRev: 2}); err != nil {
			return err
		}
		return b.svc.ApplyGraceStarted(b.ctx, tx, &kafkacontracts.SubscriptionGraceStartedEvent{TelegramID: 4, GraceUntil: graceUntil, AccessRev: 6})
	})
	b.deliver()
	b.wantIdle("сразу после событий")
	b.tenMinutesLater()
	b.wantIdle("через 10 минут")
}

func TestReconcileFollowsServerConfig(t *testing.T) {
	b := newBench(t)
	for tg := int64(1); tg <= 4; tg++ {
		b.subscribe(tg, "active", 20*24*time.Hour, 1)
	}
	b.subscribe(5, "trial", 24*time.Hour, 1)
	b.settle()
	b.wantIdle("до правок")

	// Переименование и порядок строк подписки — не повод рассылать ключи.
	b.exec(`UPDATE vpn_pool_items SET title = 'Новое название', updated_at = now()`)
	b.exec(`UPDATE vpn_xhttp_endpoints SET remarks = 'Новое название', sort_order = 5`)
	b.wantIdle("после переименования")

	// Инбаунд сменился только в США: отправка только туда.
	b.exec(`UPDATE vpn_xhttp_endpoints SET inbound_tag = 'vless-xhttp-new-in' WHERE server_key = $1`, benchUS)
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonChanged, 4)) {
		t.Fatalf("после смены инбаунда: %+v", res.Sent)
	}
	if b.nodes[benchUS].syncs != 4 || b.nodes[benchAT].syncs != 0 {
		t.Fatalf("команд: США %d, Австрия %d", b.nodes[benchUS].syncs, b.nodes[benchAT].syncs)
	}

	// Ревизия доступа выросла без события (перевыпуск ссылки).
	b.exec(`UPDATE user_subscriptions SET access_rev = access_rev + 1 WHERE telegram_id = 5`)
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonChanged, 1)) {
		t.Fatalf("после перевыпуска ссылки: %+v", res.Sent)
	}
	b.wantIdle("после всех правок")
}

func TestReconcileUnconfirmedAndMissing(t *testing.T) {
	b := newBench(t)
	for tg := int64(1); tg <= 3; tg++ {
		b.subscribe(tg, "active", 20*24*time.Hour, 1)
	}
	b.settle()
	us := b.nodes[benchUS]

	// Команда потерялась: узел её не подтвердил.
	b.exec(`UPDATE vpn_device_credentials SET last_synced_at = last_sent_at - interval '1 second', last_synced_rev = 0
	        WHERE telegram_id = 1 AND node_id = $1`, benchUS)
	b.exec(`UPDATE vpn_device_credentials SET last_sent_at = now() - interval '1 minute' WHERE telegram_id = 1 AND node_id = $1`, benchUS)
	b.wantIdle("команда ушла минуту назад — ждём")
	b.exec(`UPDATE vpn_device_credentials SET last_sent_at = now() - interval '6 minutes' WHERE telegram_id = 1 AND node_id = $1`, benchUS)

	// Узел без связи: повторы только удлинили бы его очередь.
	b.exec(`UPDATE vpn_servers SET last_heartbeat_at = now() - interval '1 hour' WHERE node_id = $1`, benchUS)
	b.wantIdle("узел без связи")
	b.exec(`UPDATE vpn_servers SET last_heartbeat_at = now() WHERE node_id = $1`, benchUS)
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonUnconfirmed, 1)) || us.syncs != 1 {
		t.Fatalf("узел снова на связи: %+v", res.Sent)
	}
	b.tenMinutesLater()
	b.wantIdle("после подтверждения")

	// Подтверждённого ключа нет в списке узла.
	for key, p := range us.profiles {
		if p.telegramID == 2 {
			delete(us.profiles, key)
		}
	}
	b.report()
	res := b.pass()
	if !reflect.DeepEqual(res.Sent, sent(reasonMissing, 1)) || us.syncs != 1 || len(us.users()) != 3 {
		t.Fatalf("пропавший ключ: %+v, на узле %v", res.Sent, us.users())
	}
	b.tenMinutesLater()
	b.wantIdle("после возврата ключа")

	// Свежесозданный ключ ещё не попал в отчёт — это не пропажа.
	b.subscribe(9, "active", 24*time.Hour, 1)
	b.pass()
	b.exec(`UPDATE vpn_device_credentials SET last_sent_at = last_sent_at - interval '6 minutes' WHERE telegram_id = 9`)
	b.wantIdle("ключ моложе отчёта")

	// Старый список ни о чём не говорит.
	b.age(10 * time.Minute)
	b.exec(`UPDATE vpn_node_telemetry SET listed_keys = '{}', listed_accounts = '{}'`)
	b.wantIdle("список устарел")
}

func TestReconcileRestoresNodeThatLostUsers(t *testing.T) {
	b := newBench(t)
	const users = 40
	for tg := int64(1); tg <= users; tg++ {
		b.subscribe(tg, "active", 20*24*time.Hour, 1)
	}
	b.settle()
	at := b.nodes[benchAT]

	// Узел переустановлен: state.json пуст, список ключей он не присылает.
	at.profiles = map[string]fakeProfile{}
	b.report()
	res := b.pass()
	if !reflect.DeepEqual(res.Sent, sent(reasonNodeLost, users)) || at.syncs != users || b.nodes[benchUS].syncs != 0 {
		t.Fatalf("после переустановки: %+v, команд США %d", res.Sent, b.nodes[benchUS].syncs)
	}
	b.tenMinutesLater()
	b.wantIdle("узел восстановлен")

	// Пропал один инбаунд: агент выключил его профили, email остались в списке.
	at.missingInbounds["hysteria-in"] = true
	for key, p := range at.profiles {
		if key[:len("hysteria-in|")] == "hysteria-in|" {
			p.enabled = false
			at.profiles[key] = p
		}
	}
	b.report()
	b.wantIdle("небольшая недостача: ждём второго прохода")
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonNodeLost, users)) {
		t.Fatalf("второй проход с недостачей: %+v", res.Sent)
	}
	b.tenMinutesLater()
	b.wantIdle("инбаунда всё ещё нет: повтор не раньше чем через час")

	// Инбаунд вернулся — следующая попытка возвращает профили.
	delete(at.missingInbounds, "hysteria-in")
	b.rec.shortages[benchAT].nextAt = time.Now().Add(-time.Second)
	b.pass()
	if got := at.enabledProfiles(); got != users*3 {
		t.Fatalf("профилей после возврата инбаунда %d, ожидалось %d", got, users*3)
	}
	b.tenMinutesLater()
	b.wantIdle("инбаунд вернулся")
	if len(b.rec.shortages) != 0 {
		t.Fatalf("недостача не снята: %+v", b.rec.shortages)
	}
}

func TestReconcileRevokesAccessClosedWithoutEvent(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 2) // бонус или оплата — доступ есть
	b.subscribe(2, "trial", 24*time.Hour, 1)     // подписка закроется без события
	b.subscribe(3, "active", 24*time.Hour, 1)    // закроется только что
	b.settle()

	b.exec(`UPDATE user_subscriptions SET status = 'expired', access_rev = 2, expires_at = now() - interval '1 hour', updated_at = now() - interval '20 minutes' WHERE telegram_id = 2`)
	b.exec(`UPDATE user_subscriptions SET status = 'expired', access_rev = 2, expires_at = now() - interval '1 minute', updated_at = now() WHERE telegram_id = 3`)
	res := b.pass()
	if res.Closed != 1 || res.Strays != 0 || len(res.Sent) != 0 {
		t.Fatalf("проход: %+v", res)
	}
	if got := b.nodes[benchAT].users(); !reflect.DeepEqual(got, []int64{1, 3}) {
		t.Fatalf("на узле остались %v, ожидались 1 и 3 (3 закроет обычный путь)", got)
	}
	if n := b.count(`SELECT count(*) FROM vpn_device_credentials WHERE telegram_id = 2 AND enabled`); n != 0 {
		t.Fatalf("включённых учёток %d", n)
	}
	if n := b.count(`SELECT count(*) FROM vpn_user_access WHERE telegram_id = 2 AND status = 'expired' AND access_rev = 2`); n != 1 {
		t.Fatal("проекция доступа не закрыта")
	}
	b.report()
	b.wantIdle("второй проход")

	// Человек вернулся: новая ревизия, ключ снова на узле.
	b.subscribe(2, "active", 30*24*time.Hour, 3)
	b.pass()
	if got := b.nodes[benchUS].users(); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
		t.Fatalf("после возврата на узле %v", got)
	}

	// Подписку продлили между выборкой и отзывом — отзыва нет.
	if done, err := b.svc.revokeClosedUser(b.ctx, 2); err != nil || done {
		t.Fatalf("отзыв действующей подписки: done=%v err=%v", done, err)
	}
}

func TestReconcileRevokesStrayKeys(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 2)
	b.subscribe(2, "active", 20*24*time.Hour, 5)
	b.subscribe(3, "expired", -48*time.Hour, 7)
	b.settle()

	us := b.nodes[benchUS]
	put := func(n *fakeNode, tg, rev int64) {
		for _, inbound := range []string{"vless-reality-in", "vless-xhttp-in"} {
			n.profiles[fmt.Sprintf("%s|tg-%d-x@vpn-platform.local", inbound, tg)] = fakeProfile{telegramID: tg, rev: rev, enabled: true}
		}
	}
	// Узел, убранный из базы, но на связи: ключи людей с доступом и без него.
	retired := b.addNode("us-main-3")
	put(retired, 1, 2)
	put(retired, 2, 4)
	put(retired, 3, 6)
	// На рабочем узле: ключ человека, которого нет в базе, и ключ закончившейся
	// подписки, у которой учётки в базе нет.
	put(us, 777, 12)
	put(us, 3, 6)

	b.report()
	if res := b.pass(); res.Strays != 0 {
		t.Fatalf("первый проход только замечает лишние ключи: %+v", res)
	}
	b.tenMinutesLater()
	res := b.pass()
	if res.Strays != 5 || len(res.Sent) != 0 || res.Closed != 0 {
		t.Fatalf("второй проход: %+v", res)
	}
	if got := retired.users(); len(got) != 0 {
		t.Fatalf("на убранном узле остались ключи %v", got)
	}
	if got := us.users(); !reflect.DeepEqual(got, []int64{1, 2}) {
		t.Fatalf("на рабочем узле %v, ожидались 1 и 2", got)
	}
	if got := b.nodes[benchAT].users(); !reflect.DeepEqual(got, []int64{1, 2}) {
		t.Fatalf("второй рабочий узел затронут: %v", got)
	}
	b.tenMinutesLater()
	b.wantIdle("после чистки")

	// Человек, чей прежний ключ отозван как неизвестный, пришёл в бот: у его
	// устройства своё имя ключа, и выключенный профиль ему не мешает.
	put(us, 778, 3)
	b.tenMinutesLater()
	b.pass()
	b.tenMinutesLater()
	b.pass()
	b.subscribe(778, "active", 24*time.Hour, 1)
	b.pass()
	if got := us.users(); !reflect.DeepEqual(got, []int64{1, 2, 778}) {
		t.Fatalf("новый человек не получил ключ: %v", got)
	}

	// Узел помнит ключ устройства с ревизией больше нынешней (базу восстановили
	// из копии) и команду пропускает. Центр видит, что ключа в списке нет, и
	// повторяет; через сутки агент забывает выключенные профили — и ключ
	// появляется.
	b.subscribe(779, "active", 24*time.Hour, 1)
	for _, inbound := range []string{"vless-reality-in", "vless-xhttp-in", "hysteria-in"} {
		us.profiles[inbound+"|"+deviceEmail(b.device(779), "cas-main")] = fakeProfile{telegramID: 779, rev: 1 << 40}
	}
	b.pass()
	b.tenMinutesLater()
	if res := b.pass(); res.Sent[reasonMissing] != 1 {
		t.Fatalf("узел пропустил команду, а Центр её не повторил: %+v", res)
	}
	us.pruneDisabled()
	b.tenMinutesLater()
	b.pass()
	if got := us.users(); !reflect.DeepEqual(got, []int64{1, 2, 778, 779}) {
		t.Fatalf("ключ не вернулся: %v", got)
	}
}

// Проход, который не смог прочитать данные, удачным не считается: по времени
// последнего удачного прохода срабатывает алерт NodeReconcileStalled.
func TestReconcileFailedPassIsNotCounted(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.settle()
	lastRun := func() float64 {
		return gatherNodeMetrics(t, commonmetrics.ReconcileLastRun)["vpn_platform_reconcile_last_run_timestamp"][0].value
	}

	commonmetrics.ReconcileLastRun.WithLabelValues().Set(1)
	b.exec(`ALTER TABLE vpn_reality_endpoints RENAME TO vpn_reality_endpoints_away`)
	b.rec.pass(b.ctx)
	if got := lastRun(); got != 1 {
		t.Fatalf("неудачный проход засчитан: %v", got)
	}
	b.exec(`ALTER TABLE vpn_reality_endpoints_away RENAME TO vpn_reality_endpoints`)
	b.rec.pass(b.ctx)
	if got := lastRun(); time.Since(time.Unix(int64(got), 0)) > time.Minute {
		t.Fatalf("удачный проход не засчитан: %v", got)
	}
	b.wantIdle("после сбоя чтения")
}

// Пустой список серверов — неполная база (например, идёт восстановление из
// копии), а не вывод всех узлов: доступ у людей не отбирается.
func TestReconcileKeepsKeysWhenServerListIsEmpty(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.subscribe(2, "trial", 24*time.Hour, 1)
	b.settle()
	before := b.nodes[benchAT].users()

	b.exec(`DELETE FROM vpn_pool_items`)
	b.exec(`DELETE FROM vpn_servers`)
	for i := 0; i < 3; i++ {
		b.tenMinutesLater()
		if res := b.pass(); res.Strays != 0 || res.Closed != 0 {
			t.Fatalf("проход %d: %+v", i+1, res)
		}
	}
	if got := b.nodes[benchAT].users(); len(got) == 0 || !reflect.DeepEqual(got, before) {
		t.Fatalf("на узле остались %v, было %v", got, before)
	}
}

// Ключ действующего устройства на рабочем узле, где у него нет учётки, не
// снимается: его приложение могло не обновить подписку после смены сервера.
func TestReconcileKeepsKeysOfUsersWithAccessOnWorkingNodes(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "trial", 24*time.Hour, 1)
	b.settle()
	us := b.nodes[benchUS]
	us.profiles["vless-reality-in|"+deviceEmail(b.device(1), "cas-main")] = fakeProfile{telegramID: 1, rev: 1, enabled: true}
	for i := 0; i < 3; i++ {
		b.tenMinutesLater()
		b.wantIdle(fmt.Sprintf("проход %d", i+1))
	}
	// Прежний общий ключ, который аккаунту больше не положен, снимается, хотя
	// подписка действует; ключ устройства рядом с ним остаётся.
	us.profiles["vless-reality-in|tg-1-cas-main@vpn-platform.local"] = fakeProfile{telegramID: 1, rev: 1, enabled: true}
	b.tenMinutesLater()
	b.pass()
	b.tenMinutesLater()
	if res := b.pass(); res.Strays != 1 || us.enabledProfiles() != 1 {
		t.Fatalf("прежний общий ключ: %+v, профилей на узле %d", res, us.enabledProfiles())
	}
	// Доступ закончился — ключ снимается вместе с остальными.
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: 1, SuspendedAt: time.Now().UTC(), AccessRev: 2})
	})
	b.exec(`UPDATE user_subscriptions SET status = 'expired', access_rev = 2, expires_at = now() WHERE telegram_id = 1`)
	b.deliver()
	b.tenMinutesLater()
	b.pass()
	b.tenMinutesLater()
	if res := b.pass(); res.Strays != 1 || len(us.users()) != 0 {
		t.Fatalf("после окончания доступа: %+v, на узле %v", res, us.users())
	}
}

// CDN-квота: исчерпание снимает только CDN-профиль, и сверка его не
// возвращает; после сброса периода — возвращает сама (см. runCalendarReset).
func TestReconcileFollowsCDNQuota(t *testing.T) {
	b := newBench(t)
	b.svc.cfg.CDNQuota = CDNQuotaPolicy{Enabled: true, Enforce: true, LimitBytes: 1000}
	b.exec(`INSERT INTO vpn_cdn_endpoints (cdn_key, server_key, address, inbound_tag) VALUES ('us-cdn', $1, 'cdn.example', 'cdn-in')`, benchUS)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.subscribe(2, "active", 20*24*time.Hour, 1)
	b.settle()
	us := b.nodes[benchUS]
	cdnKeys := func() (n int) {
		for key, p := range us.profiles {
			if p.enabled && key[:len("cdn-in|")] == "cdn-in|" {
				n++
			}
		}
		return n
	}
	if cdnKeys() != 2 {
		t.Fatalf("CDN-профилей %d, ожидалось 2", cdnKeys())
	}

	b.inTx(func(tx pgx.Tx) error {
		for _, total := range []int64{0, 5000} { // первое наблюдение — база, второе — исчерпание
			if err := b.svc.applyCDNQuota(b.ctx, tx, benchUS, benchUS, map[int64][2]int64{1: {0, total}}, time.Now().UTC()); err != nil {
				return err
			}
		}
		return nil
	})
	b.deliver()
	if cdnKeys() != 1 || len(us.users()) != 2 {
		t.Fatalf("после исчерпания: CDN-профилей %d, людей %v", cdnKeys(), us.users())
	}
	for i := 0; i < 3; i++ {
		b.tenMinutesLater()
		b.pass()
		if cdnKeys() != 1 {
			t.Fatalf("проход %d вернул исчерпанный CDN-профиль", i+1)
		}
	}
	b.tenMinutesLater()
	b.wantIdle("квота исчерпана, расхождений нет")

	b.exec(`UPDATE vpn_user_cdn_quota SET period_key = 'cal:2000-01'`)
	b.svc.runCalendarReset(b.ctx, 100)
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonChanged, 1)) || cdnKeys() != 2 {
		t.Fatalf("после сброса периода: %+v, CDN-профилей %d", res.Sent, cdnKeys())
	}
}

// Слишком много «неизвестных» — это не забытые ключи, а неполная база.
func TestReconcileRefusesToRevokeUnknownMass(t *testing.T) {
	b := newBench(t)
	for tg := int64(1); tg <= 30; tg++ {
		b.subscribe(tg, "active", 20*24*time.Hour, 1)
	}
	b.settle()
	// Базу восстанавливают из копии: подписки ещё не вернулись.
	b.exec(`CREATE TABLE saved AS TABLE user_subscriptions`)
	b.exec(`DELETE FROM user_subscriptions WHERE telegram_id > 5`)
	b.exec(`UPDATE vpn_device_credentials SET updated_at = now() - interval '1 hour'`)
	for i := 0; i < 3; i++ {
		b.report()
		if res := b.pass(); res.Closed != 0 || res.Strays != 0 {
			t.Fatalf("проход %d отозвал доступ: %+v", i+1, res)
		}
	}
	b.exec(`DELETE FROM vpn_device_credentials WHERE telegram_id > 5`)
	for i := 0; i < 3; i++ {
		b.report()
		if res := b.pass(); res.Closed != 0 || res.Strays != 0 {
			t.Fatalf("без учёток, проход %d: %+v", i+1, res)
		}
	}
	if n := len(b.nodes[benchUS].users()); n != 30 {
		t.Fatalf("на узле осталось %d из 30", n)
	}
	b.exec(`INSERT INTO user_subscriptions SELECT * FROM saved WHERE telegram_id > 5`)
	b.pass()
	b.tenMinutesLater()
	b.wantIdle("после восстановления базы")
}

// Подписка закончилась, пока проход шёл по списку: учётка не включается обратно.
func TestReconcileDoesNotResurrectClosedAccess(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", time.Hour, 1)
	b.settle()
	b.exec(`UPDATE vpn_xhttp_endpoints SET inbound_tag = 'other-in'`)
	snap, err := b.rec.loadSnapshot(b.ctx)
	if err != nil {
		t.Fatal(err)
	}
	plans, _, err := b.rec.planActive(b.ctx, snap)
	if err != nil || len(plans) != 1 {
		t.Fatalf("план %+v, err %v", plans, err)
	}
	b.exec(`UPDATE user_subscriptions SET status = 'expired', access_rev = 2, expires_at = now() WHERE telegram_id = 1`)
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: 1, SuspendedAt: time.Now().UTC(), AccessRev: 2})
	})
	done, err := b.svc.reconcileSyncUser(b.ctx, &plans[0])
	if err != nil || done {
		t.Fatalf("done=%v err=%v", done, err)
	}
	b.deliver()
	if n := b.count(`SELECT count(*) FROM vpn_device_credentials WHERE enabled`); n != 0 || len(b.nodes[benchUS].users()) != 0 {
		t.Fatalf("включённых учёток %d, ключей %v", n, b.nodes[benchUS].users())
	}
}
