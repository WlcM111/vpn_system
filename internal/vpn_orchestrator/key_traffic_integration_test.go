//go:build integration

package vpn_orchestrator

import (
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// trafficReport — отчёт узла США, снятый в момент at.
func (b *bench) trafficReport(at time.Time, xray *time.Time, items ...kafkacontracts.VPNNodeTrafficItem) {
	b.t.Helper()
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplyNodeTraffic(b.ctx, tx, &kafkacontracts.VPNNodeTrafficEvent{
			Type: kafkacontracts.VPNEventNodeTraffic, NodeID: benchUS, ServerKey: benchUS, Items: items,
			CreatedAt: at, XrayStartedAt: xray, HysteriaAccounting: xray != nil,
		})
	})
}

type userTraffic struct {
	up, down, cdnUp, cdnDown int64
	reported, traffic        *time.Time
	connect                  *time.Time
}

func (b *bench) userTraffic(accountID int64) userTraffic {
	b.t.Helper()
	var u userTraffic
	err := b.pool.QueryRow(b.ctx, `
		SELECT uplink, downlink, cdn_uplink, cdn_downlink, reported_at, last_traffic_at, last_connect_at
		FROM vpn_user_traffic_node WHERE telegram_id = $1 AND node_id = $2`, accountID, benchUS).
		Scan(&u.up, &u.down, &u.cdnUp, &u.cdnDown, &u.reported, &u.traffic, &u.connect)
	if err != nil && err != pgx.ErrNoRows {
		b.t.Fatal(err)
	}
	return u
}

func key(accountID int64, email string, up, down int64) kafkacontracts.VPNNodeTrafficItem {
	return kafkacontracts.VPNNodeTrafficItem{TelegramID: accountID, Email: email, Uplink: up, Downlink: down}
}

// Отчёт узла: показания, время снятия, подключения и полнота. По этим данным
// решается, нужна ли человеку помощь с подключением.
func TestTrafficReportTelemetry(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 24*time.Hour, 1)
	b.pass()
	email := deviceEmail(b.device(1), "cas-main")
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	at := func(m int) time.Time { return base.Add(time.Duration(m) * time.Minute) }
	node := func() (reported time.Time, xray *time.Time, hysteria bool, keys []string) {
		t.Helper()
		if err := b.pool.QueryRow(b.ctx, `SELECT reported_at, xray_started_at, hysteria_accounting, listed_keys FROM vpn_node_telemetry WHERE node_id = $1`, benchUS).
			Scan(&reported, &xray, &hysteria, &keys); err != nil {
			t.Fatal(err)
		}
		return
	}

	started := at(-60)
	b.trafficReport(at(1), &started, key(1, email, 0, 0))
	if reported, _, _, keys := node(); !reported.Equal(at(1)) || len(keys) != 1 || keys[0] != email || b.userTraffic(1).traffic != nil {
		t.Fatalf("пустой отчёт: %s %v %+v", reported, keys, b.userTraffic(1))
	}
	b.trafficReport(at(2), &started, key(1, email, 10, 0))
	b.trafficReport(at(3), &started, key(1, email, 10, 0)) // счётчик не вырос
	if u := b.userTraffic(1); u.up != 10 || !u.traffic.Equal(at(2)) {
		t.Fatalf("время трафика: %+v", u)
	}

	// Опоздавший отчёт и повтор: ни счётчик, ни время назад не идут.
	connect := at(4)
	last := key(1, email, 20, 5)
	last.LastConnectAt = &connect
	b.trafficReport(at(5), &started, last)
	b.trafficReport(at(2), nil, key(1, email, 10, 0))
	b.trafficReport(at(5), &started, last)
	u := b.userTraffic(1)
	if u.up != 20 || u.down != 5 || !u.traffic.Equal(at(5)) || u.connect == nil || !u.connect.Equal(connect) {
		t.Fatalf("после опоздавшего отчёта: %+v", u)
	}
	if reported, xray, hysteria, _ := node(); !reported.Equal(at(5)) || xray == nil || !xray.Equal(started) || !hysteria {
		t.Fatalf("опоздавший отчёт изменил состояние узла: %s %v %v", reported, xray, hysteria)
	}

	// Часы узла спешат: будущее время не принимается, и следующий отчёт
	// с верными часами не теряется.
	b.trafficReport(time.Now().Add(3*time.Hour), &started, key(1, email, 30, 5))
	if reported, _, _, _ := node(); reported.After(time.Now().Add(time.Minute)) {
		t.Fatalf("время из будущего: %s", reported)
	}
	time.Sleep(5 * time.Millisecond)
	b.trafficReport(time.Now(), &started, key(1, email, 31, 5))
	if got := b.userTraffic(1).up; got != 31 {
		t.Fatalf("отчёт после поправки часов потерян: %d", got)
	}

	// Устройство видно как используемое.
	if n := b.count(`SELECT count(*) FROM subscription_devices WHERE id = $1 AND last_traffic_at > now() - interval '1 minute'`, b.device(1)); n != 1 {
		t.Fatal("у устройства нет отметки о трафике")
	}
}

// Трафик человека — сумма приростов: исчезнувший ключ не уменьшает её и не
// останавливает счёт, а сброс счётчика узла ничего не начисляет дважды.
func TestTrafficSurvivesKeyChanges(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 24*time.Hour, 1)
	first, second := deviceEmail(b.device(1), "cas-main"), deviceEmail(b.addDevice(1, 2), "cas-main")
	at := time.Now().UTC().Add(-time.Hour)
	next := func() time.Time { at = at.Add(time.Minute); return at }

	b.trafficReport(next(), nil, key(1, first, 100, 1000), key(1, second, 10, 200))
	b.trafficReport(next(), nil, key(1, first, 150, 1500), key(1, second, 10, 200))
	if u := b.userTraffic(1); u.up != 160 || u.down != 1700 {
		t.Fatalf("два устройства: %+v", u)
	}
	// Второе устройство отключили: его ключа в отчётах больше нет.
	b.trafficReport(next(), nil, key(1, first, 160, 1600))
	b.trafficReport(next(), nil, key(1, first, 170, 1700))
	if u := b.userTraffic(1); u.up != 180 || u.down != 1900 {
		t.Fatalf("после отключения: %+v", u)
	}
	// Узел переустановлен: счётчики начались заново.
	b.trafficReport(next(), nil, key(1, first, 1, 5))
	b.trafficReport(next(), nil, key(1, first, 3, 25))
	if u := b.userTraffic(1); u.up != 182 || u.down != 1920 {
		t.Fatalf("после сброса счётчика: %+v", u)
	}
	// Дважды названный ключ не ломает отчёт.
	b.trafficReport(next(), nil, key(1, first, 4, 26), key(1, first, 4, 26))
	if u := b.userTraffic(1); u.up != 183 || u.down != 1921 {
		t.Fatalf("после повторного ключа: %+v", u)
	}
}

// Накопленный трафик прежнего общего ключа уже учтён: после выкладки он не
// прибавляется второй раз, а новый — прибавляется.
func TestTrafficOfImportedKeyIsNotCountedTwice(t *testing.T) {
	b := newBench(t)
	b.legacyUser(1, 1)
	b.exec(`INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink) VALUES (1, $1, 500, 9000)`, benchUS)
	if _, err := b.svc.repo.ImportSharedKeys(b.ctx); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-time.Minute)
	b.trafficReport(at, nil, key(1, "tg-1-cas-main@vpn-platform.local", 510, 9100))
	if u := b.userTraffic(1); u.up != 500 || u.down != 9000 {
		t.Fatalf("первый отчёт после выкладки: %+v", u)
	}
	b.trafficReport(at.Add(30*time.Second), nil, key(1, "tg-1-cas-main@vpn-platform.local", 530, 9400))
	if u := b.userTraffic(1); u.up != 520 || u.down != 9300 {
		t.Fatalf("прирост общего ключа: %+v", u)
	}
}

// Расход CDN нельзя обнулить, отключив устройство, и он не начисляется тому,
// кто накопил трафик раньше, чем появилась его квота.
func TestCDNQuotaCannotBeResetByDevices(t *testing.T) {
	b := newBench(t)
	b.svc.cfg.CDNQuota = CDNQuotaPolicy{Enabled: true, LimitBytes: 1000}
	b.exec(`INSERT INTO vpn_cdn_endpoints (cdn_key, server_key, address, inbound_tag) VALUES ('us-cdn', $1, 'cdn.example', 'cdn-in')`, benchUS)
	b.subscribe(1, "active", 24*time.Hour, 1)
	first, second := deviceEmail(b.device(1), "cas-main"), deviceEmail(b.addDevice(1, 2), "cas-main")
	cdn := func(email string, up, down int64) kafkacontracts.VPNNodeTrafficItem {
		item := key(1, cdnEmail(email), up, down)
		item.InboundTag = "cdn-in"
		return item
	}
	used := func() (up, down int64) {
		t.Helper()
		up, down, err := b.svc.repo.SumCDNUsageForUser(b.ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		return up, down
	}
	at := time.Now().UTC().Add(-time.Hour)
	next := func() time.Time { at = at.Add(time.Minute); return at }

	b.trafficReport(next(), nil, key(1, first, 70, 700), cdn(first, 100, 200), cdn(second, 1, 2))
	if up, down := used(); up != 101 || down != 202 {
		t.Fatalf("первый отчёт: %d/%d", up, down)
	}
	b.trafficReport(next(), nil, cdn(first, 100, 200)) // второе устройство отключено
	b.trafficReport(next(), nil, cdn(first, 150, 350))
	if up, down := used(); up != 151 || down != 352 {
		t.Fatalf("после отключения устройства: %d/%d", up, down)
	}
	// Новый период: ноль по обоим направлениям. Раньше восходящая часть
	// прошлого периода оставалась на экране приложения.
	b.inTx(func(tx pgx.Tx) error {
		_, err := b.svc.repo.ResetQuotaForUserTx(b.ctx, tx, 1, "pay:1", 1000, time.Now())
		return err
	})
	if up, down := used(); up != 0 || down != 0 {
		t.Fatalf("после нового периода: %d/%d", up, down)
	}
	b.trafficReport(next(), nil, cdn(first, 160, 370))
	if up, down := used(); up != 10 || down != 20 {
		t.Fatalf("расход нового периода: %d/%d", up, down)
	}
}

// Узел до следующей команды знает прежний номер аккаунта: трафик идёт тому, к
// кому перешло устройство.
func TestTrafficFollowsMergedAccount(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 24*time.Hour, 1)
	b.subscribe(2, "expired", -time.Hour, 1)
	b.pass()
	device := b.device(1)
	b.exec(`UPDATE accounts SET merged_into = 1, telegram_id = NULL WHERE account_id = 2`)
	b.trafficReport(time.Now().UTC().Add(-time.Minute), nil,
		key(2, deviceEmail(device, "cas-main"), 5, 50), key(2, "tg-2-cas-main@vpn-platform.local", 0, 0))
	if u := b.userTraffic(1); u.up != 5 || u.down != 50 {
		t.Fatalf("трафик по устройству: %+v", u)
	}
	// Без учётки владелец узнаётся по объединению.
	b.trafficReport(time.Now().UTC(), nil, key(2, "tg-2-cas-main@vpn-platform.local", 7, 70))
	if u := b.userTraffic(1); u.up != 12 || u.down != 120 {
		t.Fatalf("трафик по прежнему номеру: %+v", u)
	}
	if u := b.userTraffic(2); u.up != 0 {
		t.Fatalf("трафик записан объединённому аккаунту: %+v", u)
	}
}
