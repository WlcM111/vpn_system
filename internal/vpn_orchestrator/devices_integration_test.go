//go:build integration

package vpn_orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// Подписка по устройствам: HTTP-запрос приложения → место → ключи → узлы.
//
//   go test -tags=integration ./internal/vpn_orchestrator/ -run Device
// ============================================================================

// legacyUser — человек, заведённый прежней версией: общий ключ на оба сервера в
// старой таблице, узлы его держат.
func (b *bench) legacyUser(telegramID, rev int64) {
	b.t.Helper()
	b.exec(`INSERT INTO telegram_users (telegram_id) VALUES ($1)`, telegramID)
	b.exec(`INSERT INTO accounts (account_id, telegram_id) VALUES ($1, $1) ON CONFLICT DO NOTHING`, telegramID)
	b.exec(`INSERT INTO user_subscriptions (telegram_id, status, country_code, expires_at, access_rev) VALUES ($1, 'active', 'LT', now() + interval '20 days', $2)`, telegramID, rev)
	for item, server := range map[string]string{"cas-main": benchUS, "cas-main-2-main": benchAT} {
		email := fmt.Sprintf("tg-%d-%s@vpn-platform.local", telegramID, item)
		b.exec(`
			INSERT INTO vpn_user_node_credentials (telegram_id, item_key, server_key, node_id, inbound_tag, email, vless_uuid,
				access_rev, enabled, last_synced_rev, last_synced_at, last_sent_at, desired_hash, created_at)
			VALUES ($1, $2, $3, $3, 'vless-reality-in', $4, gen_random_uuid()::text, $5, true, $5, now() - interval '1 hour', now() - interval '2 hours', '', now() - interval '60 days')`,
			telegramID, item, server, email, rev)
		for _, inbound := range []string{"vless-reality-in", "vless-xhttp-in", "hysteria-in"} {
			b.nodes[server].profiles[inbound+"|"+email] = fakeProfile{telegramID: telegramID, rev: rev, enabled: true}
		}
	}
}

// token — личная ссылка человека.
func (b *bench) token(accountID int64) string {
	b.t.Helper()
	token := fmt.Sprintf("token-%d", accountID)
	b.exec(`INSERT INTO subscription_tokens (telegram_id, token) VALUES ($1, $2) ON CONFLICT DO NOTHING`, accountID, token)
	return token
}

// phone — заголовки приложения с номером устройства n.
func phone(n int) http.Header {
	h := http.Header{}
	h.Set("User-Agent", "Happ/3.18.3/ios")
	h.Set("X-Hwid", fmt.Sprintf("hwid-%08d", n))
	h.Set("X-Device-Os", "iOS")
	h.Set("X-Ver-Os", "18.2")
	h.Set("X-Device-Model", fmt.Sprintf("iPhone %d", n))
	return h
}

// refresh — приложение обновляет подписку.
func (b *bench) refresh(token string, h http.Header) *httptest.ResponseRecorder {
	b.t.Helper()
	mux := http.NewServeMux()
	NewHTTPHandlers(b.svc).Register(mux)
	r := httptest.NewRequest(http.MethodGet, "/sub/"+token, nil)
	r.Header = h
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

// links разбирает ответ: UUID ссылок и названия заглушек.
func links(t *testing.T, w *httptest.ResponseRecorder) (uuids map[string]bool, notes []string) {
	t.Helper()
	body, err := base64.StdEncoding.DecodeString(w.Body.String())
	if err != nil {
		t.Fatalf("тело ответа: %v (%d %s)", err, w.Code, w.Body.String())
	}
	uuids = map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		u, err := url.Parse(line)
		if err != nil || (u.Scheme != "vless" && u.Scheme != "hysteria2") {
			continue
		}
		if u.Hostname() == "127.0.0.1" {
			notes = append(notes, u.Fragment)
			continue
		}
		uuids[u.User.Username()] = true
	}
	return uuids, notes
}

func (b *bench) nodeUUIDs() map[string]bool {
	out := map[string]bool{}
	for _, n := range b.nodes {
		for _, p := range n.profiles {
			if p.enabled {
				out[p.uuid] = true
			}
		}
	}
	return out
}

func TestDeviceGetsItsOwnKeys(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	b.pass()
	if n := b.nodes[benchUS].enabledProfiles(); n != 0 {
		t.Fatalf("до первого устройства на узле %d профилей", n)
	}
	token := b.token(1)

	seen := map[string]bool{}
	for n := 1; n <= 5; n++ {
		w := b.refresh(token, phone(n))
		uuids, notes := links(t, w)
		// Два сервера: по ключу на каждом, на одном сервере — один UUID для всех ссылок.
		if w.Code != 200 || len(uuids) != 2 || len(notes) != 0 {
			t.Fatalf("устройство %d: %d %v %v", n, w.Code, uuids, notes)
		}
		for u := range uuids {
			if seen[u] {
				t.Fatalf("устройство %d получило чужой ключ", n)
			}
			seen[u] = true
		}
		if w.Header().Get("subscription-always-hwid-enable") != "1" {
			t.Fatal("нет заголовка, который держит HWID включённым")
		}
	}
	b.deliver()
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, seen) {
		t.Fatalf("на узлах %d ключей, выдано %d", len(got), len(seen))
	}
	// Каждая команда несла ключи одного устройства: остальные не пересоздаются.
	if b.nodes[benchUS].syncs != 5 || b.nodes[benchUS].enabledProfiles() != 15 {
		t.Fatalf("команд %d, профилей %d", b.nodes[benchUS].syncs, b.nodes[benchUS].enabledProfiles())
	}

	// Повторное обновление — те же ключи, ни команд, ни новых устройств.
	uuids, _ := links(t, b.refresh(token, phone(3)))
	b.deliver()
	if !seen[firstKey(uuids)] || b.nodes[benchUS].syncs != 0 || b.count(`SELECT count(*) FROM subscription_devices`) != 5 {
		t.Fatalf("повторное обновление: команд %d", b.nodes[benchUS].syncs)
	}

	// Шестое — отказ: объяснение вместо серверов, заголовки для приложений и
	// одно сообщение владельцу.
	for i := 0; i < 3; i++ {
		w := b.refresh(token, phone(6))
		uuids, notes := links(t, w)
		if w.Code != 200 || len(uuids) != 0 || len(notes) != 3 || !strings.Contains(notes[0], "5 из 5") {
			t.Fatalf("шестое устройство: %d %v %v", w.Code, uuids, notes)
		}
		if w.Header().Get("X-Hwid-Max-Devices-Reached") != "true" || w.Header().Get("X-Hwid-Limit") != "true" {
			t.Fatalf("заголовки отказа: %v", w.Header())
		}
	}
	var payload []byte
	if err := b.pool.QueryRow(b.ctx, `SELECT payload FROM event_outbox WHERE topic = 'tg.notifications'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var note kafkacontracts.TgNotification
	if err := json.Unmarshal(payload, &note); err != nil {
		t.Fatal(err)
	}
	if note.TelegramID != 1 || !strings.Contains(note.Message, "iPhone 6") || len(note.Buttons) != 1 || note.Buttons[0].Action != kafkacontracts.TgActionDevices {
		t.Fatalf("сообщение владельцу: %+v", note)
	}
	if n := b.count(`SELECT count(*) FROM event_outbox WHERE topic = 'tg.notifications'`); n != 1 {
		t.Fatalf("сообщений владельцу %d", n)
	}
	// Приложение без номера — отказ с другой причиной.
	h := phone(7)
	h.Del("X-Hwid")
	if w := b.refresh(token, h); w.Header().Get("X-Hwid-Not-Supported") != "true" {
		t.Fatalf("без номера: %v", w.Header())
	}
}

func firstKey(m map[string]bool) string {
	for k := range m {
		return k
	}
	return ""
}

func (b *bench) devicesChanged(accountID int64) {
	b.t.Helper()
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplyDevicesChanged(b.ctx, tx, &kafkacontracts.SubscriptionDevicesChangedEvent{TelegramID: accountID, Reason: "test"})
	})
	b.deliver()
}

func TestDeviceDisconnectAndRestore(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	first, _ := links(t, b.refresh(token, phone(1)))
	second, _ := links(t, b.refresh(token, phone(2)))
	b.deliver()

	// Отключили первое: снимаются ровно его ключи.
	act := func(fn func(tx pgx.Tx) error) { b.t.Helper(); b.inTx(fn) }
	act(func(tx pgx.Tx) error {
		_, err := devices.DisconnectTx(b.ctx, tx, 1, b.device(1), devices.ActorSite, time.Now())
		return err
	})
	b.devicesChanged(1)
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, second) {
		t.Fatalf("после отключения на узлах %v, ожидались ключи второго устройства", got)
	}
	if b.nodes[benchUS].syncs != 0 {
		t.Fatal("отключение одного устройства пересоздало ключи другого")
	}
	w := b.refresh(token, phone(1))
	if uuids, notes := links(t, w); len(uuids) != 0 || !strings.Contains(strings.Join(notes, " "), "отключено") {
		t.Fatalf("отключённое устройство: %v %v", uuids, notes)
	}
	b.wantIdle("после отключения")

	// Вернули: ключи новые, старые не оживают.
	act(func(tx pgx.Tx) error {
		_, err := devices.RestoreTx(b.ctx, tx, 1, b.device(1), devices.ActorSite, time.Now())
		return err
	})
	b.devicesChanged(1)
	restored, _ := links(t, b.refresh(token, phone(1)))
	for u := range first {
		if restored[u] || b.nodeUUIDs()[u] {
			t.Fatal("после возврата заработал прежний ключ")
		}
	}
	if got := b.nodeUUIDs(); len(got) != 4 || !got[firstKey(restored)] {
		t.Fatalf("после возврата на узлах %v", got)
	}
	b.wantIdle("после возврата")
}

// rotate перевыпускает ссылку, как user-subscription: новый токен, устройства без
// места. Событие об этом сюда ещё не дошло.
func (b *bench) rotate(accountID int64, token string) {
	b.t.Helper()
	b.inTx(func(tx pgx.Tx) error {
		if _, err := tx.Exec(b.ctx, `UPDATE subscription_tokens SET token = $2 WHERE telegram_id = $1`, accountID, token); err != nil {
			return err
		}
		if _, err := tx.Exec(b.ctx, `UPDATE user_subscriptions SET access_rev = access_rev + 1 WHERE telegram_id = $1`, accountID); err != nil {
			return err
		}
		return devices.ResetTx(b.ctx, tx, accountID, devices.ActorSystem, time.Now())
	})
}

// Новую ссылку открыли раньше, чем дошло событие о перевыпуске: прежний ключ
// мог остаться у чужого, поэтому устройство возвращается с новым.
func TestDeviceReturnsBeforeRotationEvent(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	old, _ := links(t, b.refresh(token, phone(1)))
	lost, _ := links(t, b.refresh(token, phone(2)))
	b.deliver()

	b.rotate(1, "token-new")
	fresh, _ := links(t, b.refresh("token-new", phone(1)))
	b.deliver()
	check := func(when string) {
		t.Helper()
		now := b.nodeUUIDs()
		for u := range old {
			if fresh[u] || now[u] {
				t.Fatalf("%s: прежний ключ устройства действует", when)
			}
		}
		for u := range fresh {
			if !now[u] {
				t.Fatalf("%s: нового ключа нет на узле", when)
			}
		}
	}
	if len(fresh) != 2 {
		t.Fatalf("ключей по новой ссылке: %v", fresh)
	}
	check("до события")
	b.devicesChanged(1)
	check("после события")
	for u := range lost {
		if b.nodeUUIDs()[u] {
			t.Fatal("ключ второго устройства действует после перевыпуска")
		}
	}
	if again, _ := links(t, b.refresh("token-new", phone(1))); !reflect.DeepEqual(again, fresh) {
		t.Fatalf("после события ключи сменились ещё раз: %v вместо %v", again, fresh)
	}
	b.wantIdle("после перевыпуска")
}

// Запрос по прежней ссылке прошёл первую проверку, и тут её перевыпустили:
// места по ней уже не занять — ни знакомому устройству, ни новому.
func TestOldLinkLosesToRotation(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	b.refresh(token, phone(1))
	b.deliver()

	access, err := b.svc.repo.GetAccessByToken(b.ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	b.rotate(1, "token-new")
	for n := 1; n <= 2; n++ {
		if _, _, err := b.svc.deviceFeed(b.ctx, token, access, devices.IdentityFromRequest(phone(n))); !errors.Is(err, ErrAccessNotFound) {
			t.Fatalf("устройство %d по прежней ссылке: %v", n, err)
		}
	}
	if active, known := b.count(`SELECT count(*) FROM subscription_devices WHERE status = 'active'`),
		b.count(`SELECT count(*) FROM subscription_devices`); active != 0 || known != 1 {
		t.Fatalf("после запросов по прежней ссылке устройств %d, с доступом %d", known, active)
	}
	b.devicesChanged(1)
	if keys := b.nodeUUIDs(); len(keys) != 0 {
		t.Fatalf("ключи на узлах после перевыпуска: %v", keys)
	}
}

// Доступ закончился и вернулся: ключи те же, и приложение, которое не успело
// обновить подписку, заработает само.
func TestDeviceKeysSurviveRenewal(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	before, _ := links(t, b.refresh(token, phone(1)))
	b.deliver()

	b.exec(`UPDATE user_subscriptions SET status = 'expired', expires_at = now(), access_rev = 2`)
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: 1, SuspendedAt: time.Now(), AccessRev: 2})
	})
	b.deliver()
	if len(b.nodeUUIDs()) != 0 {
		t.Fatal("доступ закончился, а ключи на узлах остались")
	}
	if _, notes := links(t, b.refresh(token, phone(1))); !strings.Contains(strings.Join(notes, " "), "закончилась") {
		t.Fatalf("после окончания: %v", notes)
	}

	until := time.Now().Add(30 * 24 * time.Hour).UTC().Truncate(time.Microsecond)
	b.exec(`UPDATE user_subscriptions SET status = 'active', expires_at = $1, access_rev = 3`, until)
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplyActivated(b.ctx, tx, &kafkacontracts.SubscriptionActivatedEvent{TelegramID: 1, ActiveUntil: until, ActivatedAt: time.Now(), AccessRev: 3})
	})
	b.deliver()
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, before) {
		t.Fatalf("после оплаты ключи другие: %v, было %v", got, before)
	}
	// Опоздавшее событие о прошлом окончании ничего не снимает.
	b.inTx(func(tx pgx.Tx) error {
		return b.svc.ApplySuspended(b.ctx, tx, &kafkacontracts.SubscriptionSuspendedEvent{TelegramID: 1, SuspendedAt: time.Now(), AccessRev: 2})
	})
	b.deliver()
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, before) {
		t.Fatal("опоздавшее «доступ закончился» сняло ключи оплатившего")
	}
	b.wantIdle("после продления")
}

// Двенадцать телефонов приходят одновременно: места получают ровно пять.
func TestDeviceLimitHoldsUnderRace(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	var wg sync.WaitGroup
	results := make([]*httptest.ResponseRecorder, 12)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = b.refresh(token, phone(i))
		}()
	}
	wg.Wait()
	admitted := 0
	for _, w := range results {
		if w.Code != 200 {
			t.Fatalf("ответ %d: %s", w.Code, w.Body.String())
		}
		if uuids, _ := links(t, w); len(uuids) > 0 {
			admitted++
		}
	}
	if n := b.count(`SELECT count(*) FROM subscription_devices WHERE status = 'active'`); admitted != 5 || n != 5 {
		t.Fatalf("пущено %d, активных %d", admitted, n)
	}
	b.deliver()
	if n := b.nodes[benchUS].enabledProfiles(); n != 15 {
		t.Fatalf("профилей на узле %d, ожидалось 15", n)
	}
}

// Переход с общего ключа: ключи и отметки сохраняются, узлам ничего не уходит,
// обновившееся приложение получает свой ключ, а общий живёт до срока.
func TestDeviceMigrationFromSharedKey(t *testing.T) {
	b := newBench(t)
	b.legacyUser(1, 3)
	b.legacyUser(2, 1)
	n, err := b.svc.repo.ImportSharedKeys(b.ctx)
	if err != nil || n != 4 {
		t.Fatalf("перенесено %d, err %v", n, err)
	}
	if again, err := b.svc.repo.ImportSharedKeys(b.ctx); err != nil || again != 0 {
		t.Fatalf("повторный перенос: %d %v", again, err)
	}
	if n := b.count(`SELECT count(*) FROM vpn_device_credentials d JOIN vpn_user_node_credentials o USING (email, vless_uuid, access_rev) WHERE d.enabled`); n != 4 {
		t.Fatalf("ключи изменились при переносе: совпало %d", n)
	}

	token := b.token(1)
	old := phone(1)
	old.Del("X-Hwid")
	shared, _ := links(t, b.refresh(token, old))
	if len(shared) != 2 {
		t.Fatalf("приложение без номера в переходный срок: %v", shared)
	}
	own, _ := links(t, b.refresh(token, phone(1)))
	for u := range own {
		if shared[u] {
			t.Fatal("устройство с номером получило общий ключ")
		}
	}
	b.deliver()
	if got := b.nodeUUIDs(); !got[firstKey(own)] {
		t.Fatal("ключ устройства не дошёл до узла")
	}
	if n := b.count(`SELECT count(*) FROM subscription_devices WHERE account_id = 1 AND kind = 'shared' AND status = 'active'`); n != 1 {
		t.Fatal("общий ключ отключён раньше срока")
	}

	// Срок вышел: общий ключ снимается, свой остаётся.
	b.exec(`UPDATE subscription_device_policy SET shared_until = now() - interval '1 minute'`)
	b.inTx(func(tx pgx.Tx) error {
		_, err := devices.RetireSharedTx(b.ctx, tx, time.Now(), 100)
		return err
	})
	b.devicesChanged(1)
	b.devicesChanged(2)
	if got := b.nodeUUIDs(); !reflect.DeepEqual(got, own) {
		t.Fatalf("после срока на узлах %v, ожидались только ключи устройства", got)
	}
	if w := b.refresh(token, old); w.Header().Get("X-Hwid-Not-Supported") != "true" {
		t.Fatalf("приложение без номера после срока: %v", w.Header())
	}
}

// Прежняя версия строит тот же отпечаток, что и новая: после выкладки узлы не
// получают всех заново.
func TestImportedKeysAreNotResent(t *testing.T) {
	b := newBench(t)
	b.legacyUser(1, 3)
	if _, err := b.svc.repo.ImportSharedKeys(b.ctx); err != nil {
		t.Fatal(err)
	}
	access, err := b.svc.repo.GetAccessByTelegramID(b.ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := loadCatalog(b.ctx, b.svc.repo)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := b.svc.repo.ListAccountKeys(b.ctx, []int64{1})
	if err != nil {
		t.Fatal(err)
	}
	// Отпечаток считается по тем же полям, что и раньше: записываем его как
	// записала бы прежняя версия.
	for _, item := range cat.items {
		c := keys[1].Creds[credentialKey{keys[1].Devices[0], item.ItemKey}]
		for _, target := range b.svc.buildNodeTargets(access, []FeedItem{{PoolItem: item, Credential: c.UserCredential}}, cat.endpoints, nil) {
			b.exec(`UPDATE vpn_device_credentials SET desired_hash = $1 WHERE item_key = $2`, target.Hash, item.ItemKey)
		}
	}
	b.report()
	b.wantIdle("сразу после выкладки")
}

// Место освободили — ожидавшее устройство занимает его при следующем обновлении.
func TestDeviceTakesFreedPlace(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	for n := 1; n <= 6; n++ {
		b.refresh(token, phone(n))
	}
	b.deliver()
	b.inTx(func(tx pgx.Tx) error {
		_, err := devices.DisconnectTx(b.ctx, tx, 1, b.device(1), devices.ActorBot, time.Now())
		return err
	})
	b.devicesChanged(1)
	if uuids, _ := links(t, b.refresh(token, phone(6))); len(uuids) != 2 {
		t.Fatal("шестое устройство не заняло освободившееся место")
	}
	b.deliver()
	if n := b.nodes[benchUS].enabledProfiles(); n != 15 {
		t.Fatalf("профилей на узле %d", n)
	}
}

// Сбой базы — 503: приложение оставит рабочие серверы. Раньше ответ был
// «подписка закончилась», и серверы пропадали.
func TestFeedFailureKeepsServersInApps(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	if w := b.refresh(token, phone(1)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	b.exec(`ALTER TABLE vpn_reality_endpoints RENAME TO away`)
	if w := b.refresh(token, phone(1)); w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Fatalf("не читается таблица серверов: %d", w.Code)
	}
	b.exec(`ALTER TABLE away RENAME TO vpn_reality_endpoints`)
	b.exec(`UPDATE vpn_servers SET enabled = false`)
	if w := b.refresh(token, phone(1)); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("нет серверов: %d", w.Code)
	}
	b.exec(`UPDATE vpn_servers SET enabled = true`)
	if w := b.refresh(token, phone(1)); w.Code != 200 {
		t.Fatalf("после восстановления: %d", w.Code)
	}
	if _, notes := links(t, b.refresh("nobody", phone(1))); !strings.Contains(strings.Join(notes, " "), "не действует") {
		t.Fatalf("неизвестная ссылка: %v", notes)
	}
	ctx, cancel := context.WithCancel(b.ctx)
	cancel()
	mux := http.NewServeMux()
	NewHTTPHandlers(b.svc).Register(mux)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/sub/"+token, nil).WithContext(ctx)
	r.Header = phone(1)
	mux.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("база не ответила: %d", w.Code)
	}
}

// Добавили сервер — следующее обновление выдаёт и отправляет его ключ сразу, а
// не через проход сверки.
func TestDeviceGetsNewServerAtOnce(t *testing.T) {
	b := newBench(t)
	b.exec(`UPDATE vpn_servers SET enabled = false WHERE server_key = $1`, benchAT)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	b.refresh(token, phone(1))
	b.deliver()
	b.exec(`UPDATE vpn_servers SET enabled = true WHERE server_key = $1`, benchAT)
	if uuids, _ := links(t, b.refresh(token, phone(1))); len(uuids) != 2 {
		t.Fatalf("после добавления сервера: %v", uuids)
	}
	b.deliver()
	if b.nodes[benchAT].enabledProfiles() != 3 || b.nodes[benchUS].syncs != 0 {
		t.Fatalf("новый узел: профилей %d, лишних команд старому %d", b.nodes[benchAT].enabledProfiles(), b.nodes[benchUS].syncs)
	}
}

// Ответ новому устройству ждёт подтверждения узла, но не дольше KeyWait.
func TestDeviceAnswerWaitsForNodes(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.exec(`DELETE FROM subscription_devices`)
	token := b.token(1)
	b.svc.cfg.KeyWait = 600 * time.Millisecond

	started := time.Now()
	if w := b.refresh(token, phone(1)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if took := time.Since(started); took < 600*time.Millisecond || took > 3*time.Second {
		t.Fatalf("узлы молчат, а ответ занял %s", took)
	}
	b.svc.cfg.KeyWait = 20 * time.Second
	done := make(chan int, 1)
	go func() { done <- b.refresh(token, phone(2)).Code }()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case code := <-done:
			if code != 200 {
				t.Fatal(code)
			}
			// Знакомое устройство не ждёт никого.
			started = time.Now()
			b.refresh(token, phone(2))
			if took := time.Since(started); took > time.Second {
				t.Fatalf("повторное обновление заняло %s", took)
			}
			return
		case <-deadline:
			t.Fatal("ответ не дождался подтверждения узлов")
		case <-time.After(100 * time.Millisecond):
			b.deliver()
		}
	}
}

// Пробные дни поверх оплаченного срока: серверы и ключи — как у оплатившего.
func TestTrialOnTopOfPaidKeepsFullAccess(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 30*24*time.Hour, 1)
	token := b.token(1)
	b.refresh(token, phone(1))
	until := time.Now().UTC().Add(37 * 24 * time.Hour)
	b.exec(`UPDATE user_subscriptions SET expires_at = $1, access_rev = 2`, until)
	for _, c := range [][2]string{{"", "trial"}, {"active", "active"}} { // пусто — событие прежней версии
		status, want := c[0], c[1]
		b.exec(`UPDATE vpn_device_credentials SET access_rev = 1`)
		b.inTx(func(tx pgx.Tx) error {
			return b.svc.ApplyTrialStarted(b.ctx, tx, &kafkacontracts.SubscriptionTrialStartedEvent{
				Type: kafkacontracts.SubscriptionEventTrialStarted, TelegramID: 1, TrialUntil: until, AccessRev: 2, Country: "LT", Status: status,
			})
		})
		if n := b.count(`SELECT count(*) FROM vpn_user_access WHERE telegram_id = 1 AND status = $1`, want); n != 1 {
			t.Fatalf("событие со статусом %q: доступ не %s", status, want)
		}
	}
	if n := b.count(`SELECT count(*) FROM vpn_device_credentials WHERE enabled AND access_rev < 2`); n != 0 {
		t.Fatalf("новый срок не дошёл до ключей: %d", n)
	}
}

// После выкладки приложения приходят почти одновременно, а соединений с базой
// мало. Никто не должен ждать соединения, которое держит ждущий его самого.
func TestRushOfNewDevicesWithFewConnections(t *testing.T) {
	b := newBench(t)
	const people = 40
	tokens := make([]string, people)
	for i := range tokens {
		b.subscribe(int64(i+1), "active", 20*24*time.Hour, 1)
		tokens[i] = b.token(int64(i + 1))
	}
	b.exec(`DELETE FROM subscription_devices`)
	cfg := b.pool.Config()
	cfg.MaxConns = 2
	few, err := pgxpool.NewWithConfig(b.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b.svc.repo = NewRepository(few)
	b.svc.cfg.CatalogTTL = time.Millisecond // снимок серверов устаревает на каждом шагу

	var wg sync.WaitGroup
	var refused atomic.Int32
	for i, token := range tokens {
		for range 3 {
			wg.Go(func() {
				if uuids, _ := links(t, b.refresh(token, phone(i))); len(uuids) != 2 {
					refused.Add(1)
				}
			})
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		few.Close()
	case <-time.After(40 * time.Second):
		t.Fatal("запросы ждут друг друга")
	}
	if n := refused.Load(); n != 0 {
		t.Fatalf("без ключей осталось обновлений: %d", n)
	}
	if n := b.count(`SELECT count(*) FROM subscription_devices WHERE status = 'active'`); n != people {
		t.Fatalf("устройств %d, людей %d", n, people)
	}
}

// Событие об отключении потерялось: ключи снимает сверка.
func TestReconcileRevokesLostDevice(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.addDevice(1, 2)
	b.settle()
	id := b.device(1)
	b.exec(`UPDATE subscription_devices SET status = 'blocked', status_at = now() WHERE id = $1`, id)
	b.wantIdle("только что отключили: ждём событие")
	b.exec(`UPDATE subscription_devices SET status_at = now() - interval '10 minutes' WHERE id = $1`, id)
	if res := b.pass(); res.Devices != 1 {
		t.Fatalf("сверка не сняла ключи: %+v", res)
	}
	for _, n := range b.nodes {
		if n.enabledProfiles() != 3 {
			t.Fatalf("%s: профилей %d, ожидалось 3", n.nodeID, n.enabledProfiles())
		}
	}
	b.tenMinutesLater()
	b.wantIdle("после снятия")

	// Узел потерял команду отзыва: ключ виден в отчёте, и сверка повторяет.
	us := b.nodes[benchUS]
	us.profiles["vless-xhttp-in|"+deviceEmail(id, "cas-main")] = fakeProfile{telegramID: 1, rev: 1, enabled: true}
	b.tenMinutesLater()
	b.pass()
	b.tenMinutesLater()
	if res := b.pass(); res.Strays != 1 || us.enabledProfiles() != 3 {
		t.Fatalf("оставшийся ключ: %+v, профилей %d", res, us.enabledProfiles())
	}
}

// Узел потерял ключ одного устройства: возвращается только он.
func TestReconcileRepairsOneDevice(t *testing.T) {
	b := newBench(t)
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	second := b.addDevice(1, 2)
	b.settle()
	us := b.nodes[benchUS]
	for key := range us.profiles {
		if strings.Contains(key, deviceEmail(second, "cas-main")) {
			delete(us.profiles, key)
		}
	}
	b.report()
	if res := b.pass(); !reflect.DeepEqual(res.Sent, sent(reasonMissing, 1)) {
		t.Fatalf("сверка: %+v", res.Sent)
	}
	var cmd kafkacontracts.NodeSyncUserCommand
	var payload []byte
	if err := b.pool.QueryRow(b.ctx, `SELECT payload FROM event_outbox WHERE topic = 'vpn.commands' ORDER BY id DESC LIMIT 1`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &cmd); err != nil {
		t.Fatal(err)
	}
	for _, p := range cmd.Profiles {
		if p.Email != deviceEmail(second, "cas-main") {
			t.Fatalf("в команде чужой ключ: %s", p.Email)
		}
	}
}

// Предварительный просмотр для проверок на Центре ничего не меняет.
func TestPreviewFeedChangesNothing(t *testing.T) {
	b := newBench(t)
	t.Setenv("ORCHESTRATOR_ADMIN_USER", "admin")
	t.Setenv("ORCHESTRATOR_ADMIN_PASS", "secret")
	b.subscribe(1, "active", 20*24*time.Hour, 1)
	b.settle()
	state := func() string {
		var out string
		if err := b.pool.QueryRow(b.ctx, `
			SELECT (SELECT string_agg(d::text, '|' ORDER BY id) FROM subscription_devices d) || (SELECT string_agg(c::text, '|' ORDER BY device_id, item_key) FROM vpn_device_credentials c)
			       || (SELECT count(*) FROM event_outbox)`).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := state()
	mux := http.NewServeMux()
	NewHTTPHandlers(b.svc).Register(mux)
	get := func(id int64, auth bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/admin/users/%d/feed?c=happ", id), nil)
		if auth {
			r.SetBasicAuth("admin", "secret")
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	if w := get(1, false); w.Code != http.StatusUnauthorized {
		t.Fatalf("без пароля: %d", w.Code)
	}
	w := get(1, true)
	if uuids, _ := links(t, w); w.Code != 200 || len(uuids) != 2 {
		t.Fatalf("просмотр: %d %v", w.Code, uuids)
	}
	if state() != before {
		t.Fatal("просмотр изменил базу")
	}
	b.exec(`UPDATE subscription_devices SET status = 'blocked'`)
	if w := get(1, true); w.Code != http.StatusBadRequest {
		t.Fatalf("без устройств: %d", w.Code)
	}
}
