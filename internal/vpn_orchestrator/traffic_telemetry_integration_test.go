//go:build integration

package vpn_orchestrator

import (
	"context"
	"testing"
	"time"

	"vpn-platform/internal/common/testdb"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Отчёт узла: показания, время снятия, подключения и полнота. По этим данным
// решается, нужна ли человеку помощь с подключением.
func TestTrafficReportTelemetry(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	repo := NewRepository(pool)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	at := func(m int) time.Time { return base.Add(time.Duration(m) * time.Minute) }

	report := func(taken time.Time, up, down int64, connect, xray *time.Time) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		u := UserNodeTraffic{Uplink: up, Downlink: down, ReportedAt: taken}
		if connect != nil {
			u.LastConnectAt = *connect
		}
		if err := repo.UpsertUserNodeTrafficTx(ctx, tx, 1, "n1", u); err != nil {
			t.Fatal(err)
		}
		if err := repo.SaveNodeTelemetryTx(ctx, tx, "n1", &kafkacontracts.VPNNodeTrafficEvent{
			NodeID: "n1", CreatedAt: taken, XrayStartedAt: xray, HysteriaAccounting: xray != nil,
		}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	row := func() (up int64, reported time.Time, traffic, connect *time.Time) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT uplink, reported_at, last_traffic_at, last_connect_at FROM vpn_user_traffic_node`).
			Scan(&up, &reported, &traffic, &connect); err != nil {
			t.Fatal(err)
		}
		return
	}

	started := at(-60)
	report(at(1), 0, 0, nil, &started)
	if _, reported, traffic, _ := row(); !reported.Equal(at(1)) || traffic != nil {
		t.Fatalf("zero report: reported=%s traffic=%v", reported, traffic)
	}
	report(at(2), 10, 0, nil, &started)
	report(at(3), 10, 0, nil, &started) // сумма не выросла
	if _, reported, traffic, _ := row(); !reported.Equal(at(3)) || traffic == nil || !traffic.Equal(at(2)) {
		t.Fatalf("traffic time %v, reported %s", traffic, reported)
	}
	// Опоздавший отчёт: ни счётчик, ни время назад не идут.
	connect := at(4)
	report(at(5), 20, 5, &connect, &started)
	report(at(2), 10, 0, nil, nil)
	up, reported, traffic, conn := row()
	if up != 20 || !reported.Equal(at(5)) || !traffic.Equal(at(5)) || conn == nil || !conn.Equal(connect) {
		t.Fatalf("late report changed the row: %d %s %v %v", up, reported, traffic, conn)
	}
	var known *time.Time
	var hysteria bool
	if err := pool.QueryRow(ctx, `SELECT xray_started_at, hysteria_accounting FROM vpn_node_telemetry WHERE node_id='n1'`).Scan(&known, &hysteria); err != nil {
		t.Fatal(err)
	}
	if known == nil || !known.Equal(started) || !hysteria {
		t.Fatalf("late report changed the node state: %v %v", known, hysteria)
	}
	// Часы узла спешат: будущее время не принимается.
	report(time.Now().Add(3*time.Hour), 30, 5, nil, &started)
	if _, reported, _, _ := row(); reported.After(time.Now().Add(time.Minute)) {
		t.Fatalf("time from the future: %s", reported)
	}
}
