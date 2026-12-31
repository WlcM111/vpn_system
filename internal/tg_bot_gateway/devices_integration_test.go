//go:build integration

package tg_bot_gateway

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// Раздел «Управление устройствами» на настоящей базе.

func (e *dbEnv) press(id int64, data string) {
	e.handleCallbackQuery(context.Background(), &tgbotapi.CallbackQuery{
		ID: "cb", From: &tgbotapi.User{ID: id}, Data: data,
		Message: &tgbotapi.Message{MessageID: 7, Chat: &tgbotapi.Chat{ID: id, Type: "private"}},
	})
}

// paid — человек с оплаченной подпиской до конца срока days.
func (e *dbEnv) paid(id int64, days int) {
	e.say(id, fmt.Sprintf("user%d", id), "/start")
	e.exec(`INSERT INTO user_subscriptions (telegram_id, status, started_at, expires_at, trial_used)
		VALUES ($1, 'active', now(), now() + make_interval(days => $2::int), true)`, id, days)
}

func (e *dbEnv) device(id int64, n int, model, status string) int64 {
	e.t.Helper()
	var device int64
	if err := e.pool.QueryRow(context.Background(), `
		INSERT INTO subscription_devices (account_id, hwid_hash, status, app, app_version, os, os_version, model, added_at, last_seen_at)
		VALUES ($1, lpad(($2::int)::text, 64, 'a'), $3, 'Happ', '3.18.3', 'iOS', '18.2', $4, now() - make_interval(hours => 100 - $2::int), now())
		RETURNING id`, id, n, status, model).Scan(&device); err != nil {
		e.t.Fatal(err)
	}
	return device
}

func (e *dbEnv) place(id int64, days int, renew bool) {
	e.exec(`INSERT INTO subscription_device_places (account_id, paid_until, renew, created_payment_id)
		VALUES ($1, now() + make_interval(days => $2::int), $3, 'p-' || gen_random_uuid())`, id, days, renew)
}

func (e *dbEnv) edit() sentRequest { return e.ft.lastEdit(e.t) }

func labels(t *testing.T, r sentRequest) []string {
	var out []string
	for _, b := range inlineButtons(t, r) {
		out = append(out, b.Text+"="+b.Data)
	}
	return out
}

func wantText(t *testing.T, r sentRequest, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(r.Params["text"], p) {
			t.Fatalf("no %q in:\n%s", p, r.Params["text"])
		}
	}
}

// Кнопка есть в главном меню; раздел — описание, список и ровно три действия.
func TestDevicesSection(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	e.device(100, 1, "Pixel 8 <b>", "active")
	e.device(100, 2, "iPad", "active")
	e.device(100, 3, "Old", "waiting")
	if !contains(flatten(keyboardButtons(t, e.ft.last(t))), "📱 Управление устройствами") {
		t.Fatal("no button in the main menu")
	}
	e.say(100, "u", "📱 Управление устройствами")
	r := e.ft.last(t)
	wantText(t, r, "Подключено: 2 из 5", "1. <b>Pixel 8 &lt;b&gt;</b>", "2. <b>iPad</b>", "iOS 18.2 · Happ 3.18.3, код AAAA",
		"Без доступа", "Old — место есть, обновите на нём подписку", "+29 ₽ за 30 дней", "Цена не изменится", "со следующей оплаты")
	want := []string{"➕ Добавить новое устройство=d:a", "➖ Удалить устройство из подписки=d:p", "🔌 Отключить одно из устройств=d:o"}
	if got := labels(t, r); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("buttons %v", got)
	}
	// Та же кнопка под сообщениями других сервисов.
	e.press(100, "a:devices")
	wantText(t, e.ft.last(t), "Подключено: 2 из 5")
}

// Кнопок столько же, сколько устройств, в порядке добавления. Нажатие
// освобождает место, цена не меняется, действие можно отменить.
func TestDisconnectFromTheBot(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	var ids []int64
	for i, m := range []string{"First", "Second", "Third", "Fourth", "Fifth"} {
		ids = append(ids, e.device(100, i+1, m, "active"))
	}
	e.press(100, "d:o")
	got := labels(t, e.edit())
	want := []string{"1. First · AAAA", "2. Second · AAAA", "3. Third · AAAA", "4. Fourth · AAAA", "5. Fifth · AAAA"}
	if len(got) != 6 {
		t.Fatalf("buttons %v", got)
	}
	for i := range want {
		if got[i] != fmt.Sprintf("%s=d:o:%d", want[i], ids[i]) {
			t.Fatalf("button %d: %q", i, got[i])
		}
	}

	e.press(100, fmt.Sprintf("d:o:%d", ids[1]))
	wantText(t, e.edit(), "<b>Second</b> отключён", "Свободных мест: 1 из 5")
	if n := e.count(`SELECT count(*) FROM subscription_devices WHERE account_id=100 AND status='active'`); n != 4 {
		t.Fatalf("active devices: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM event_outbox WHERE event_type='subscription.devices_changed'`); n != 1 {
		t.Fatalf("events for the nodes: %d", n)
	}
	// Второе нажатие той же кнопки ничего не меняет и показывает список.
	e.press(100, fmt.Sprintf("d:o:%d", ids[1]))
	wantText(t, e.edit(), "Список успел измениться")
	if n := e.count(`SELECT count(*) FROM event_outbox WHERE event_type='subscription.devices_changed'`); n != 1 {
		t.Fatalf("events after the repeated press: %d", n)
	}
	e.press(100, fmt.Sprintf("d:b:%d", ids[1]))
	wantText(t, e.edit(), "<b>Second</b> снова в подписке", "обновите подписку")
	if n := e.count(`SELECT count(*) FROM subscription_devices WHERE account_id=100 AND status='active'`); n != 5 {
		t.Fatalf("active devices after the undo: %d", n)
	}
}

// Чужое устройство по номеру не отключить.
func TestCannotTouchAnotherAccountDevice(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	e.paid(200, 20)
	id := e.device(200, 1, "Not yours", "active")
	for _, data := range []string{fmt.Sprintf("d:o:%d", id), fmt.Sprintf("d:b:%d", id), "d:o:-1", "d:o:x", "d:zz", "d:p:everything", "d:a:new:1"} {
		e.press(100, data)
	}
	if n := e.count(`SELECT count(*) FROM subscription_devices WHERE id=$1 AND status='active'`, id); n != 1 {
		t.Fatal("another account's device was changed")
	}
	if n := e.count(`SELECT count(*) FROM event_outbox`); n != 0 {
		t.Fatalf("events: %d", n)
	}
}

// Мест нет — «Добавить» сразу ведёт к оплате; способ оплаты уходит в billing, а
// цена и срок в команду не попадают.
func TestAddPlaceLeadsToPayment(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 60)
	for i := range 5 {
		e.device(100, i+1, "Phone", "active")
	}
	e.press(100, "d:a")
	r := e.ft.last(t)
	wantText(t, r, "Ещё одно место для устройства", "58 ₽", "6 устройств", "Выберите способ оплаты")
	if got := flatten(keyboardButtons(t, r)); got[0] != btnPayMethodPlatega || got[1] != btnPayMethodYooKassa {
		t.Fatalf("payment methods %v", got)
	}
	e.say(100, "u", btnPayMethodPlatega)
	if e.pub.count() != 1 {
		t.Fatalf("commands: %d", e.pub.count())
	}
	m := e.pub.msgs[0]
	if m.Topic != commonkafka.TopicBillingCommands || m.Raw["type"] != string(kafkacontracts.BillingCommandCreateDeviceCheckout) ||
		m.Raw["telegram_id"] != float64(100) || m.Raw["payment_provider"] != "platega" || m.Raw["channel"] != "bot" || m.Raw["extend"] == true {
		t.Fatalf("command %+v", m.Raw)
	}
	for _, k := range []string{"amount", "price", "days", "plan_code"} {
		if _, ok := m.Raw[k]; ok {
			t.Fatalf("the command carries %q", k)
		}
	}
	// Повторное нажатие подряд второй счёт не просит.
	e.say(100, "u", btnPayMethodPlatega)
	if e.pub.count() != 1 {
		t.Fatalf("commands after the repeated press: %d", e.pub.count())
	}
	// «Назад» возвращает в раздел устройств, а не к тарифам.
	e.say(100, "u", btnBack)
	wantText(t, e.ft.last(t), "Управление устройствами")
	e.say(100, "u", btnPayMethodYooKassa)
	if e.pub.count() != 1 {
		t.Fatal("a place was ordered after leaving the payment step")
	}
}

// Свободные места есть — сначала говорим об этом: платить незачем.
func TestAddPlaceIsHonestAboutFreePlaces(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	e.device(100, 1, "Phone", "active")
	e.press(100, "d:a")
	r := e.edit()
	wantText(t, r, "свободные места: 4 из 5", "доплачивать не нужно")
	if got := labels(t, r); !contains(got, "➕ Добавить место — 29 ₽=d:a:new") || !contains(got, "📲 Подключить устройство=a:connect") {
		t.Fatalf("buttons %v", got)
	}
	e.press(100, "d:a:new")
	wantText(t, e.ft.last(t), "29 ₽", "Выберите способ оплаты")
}

func TestAddPlaceRefusals(t *testing.T) {
	e := newDBEnv(t)
	e.say(100, "u", "/start")
	e.press(100, "d:a")
	wantText(t, e.edit(), "к платной подписке", "5 устройств")
	e.exec(`INSERT INTO user_subscriptions (telegram_id, status, started_at, expires_at, trial_used) VALUES (100, 'trial', now(), now() + interval '5 days', true)`)
	e.press(100, "d:a:new") // кнопка со старого сообщения
	wantText(t, e.edit(), "пробный период")
	if got := labels(t, e.edit()); got[0] != "💳 Выбрать тариф=a:buy" {
		t.Fatalf("buttons %v", got)
	}
	t.Setenv("DEVICE_LIMIT_ENABLED", "false")
	e.press(100, "d:a")
	wantText(t, e.edit(), "не ограничено")
}

// «Удалить из подписки»: место остаётся до конца оплаченного срока, но в
// следующую оплату не входит. Включённые пять уменьшить нельзя.
func TestDropPlaceLowersTheNextPayment(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	e.press(100, "d:p")
	wantText(t, e.edit(), "Мест сверх тарифа у вас нет", "меньше она стать не может")

	e.place(100, 20, true)
	e.place(100, 20, true)
	prompt := func() string {
		e.say(100, "u", btnBuySubscription)
		e.say(100, "u", labelMonthly())
		return e.ft.last(t).Params["text"]
	}
	if s := prompt(); !strings.Contains(s, "сверх тарифа: 2 — 58 ₽") || !strings.Contains(s, "К оплате: 147 ₽") {
		t.Fatalf("tariff with two places:\n%s", s)
	}
	e.press(100, "d:p")
	wantText(t, e.edit(), "Мест сверх тарифа: 2", "Войдёт в следующую оплату: 2", "29 ₽ за 30 дней")
	e.press(100, "d:p:drop")
	wantText(t, e.edit(), "✅ Место удалено", "Мест сверх тарифа: 2", "Войдёт в следующую оплату: 1",
		time.Now().UTC().AddDate(0, 0, 20).Format("02.01.2006"))
	if s := prompt(); !strings.Contains(s, "сверх тарифа: 1 — 29 ₽") || !strings.Contains(s, "К оплате: 118 ₽") {
		t.Fatalf("tariff after dropping a place:\n%s", s)
	}
	e.press(100, "d:p:drop")
	e.press(100, "d:p:drop") // третьего места нет
	wantText(t, e.edit(), "уже всё так", "Войдёт в следующую оплату: 0")
	if s := prompt(); strings.Contains(s, "К оплате") || !strings.Contains(s, "89 ₽") {
		t.Fatalf("tariff without places:\n%s", s)
	}
	e.press(100, "d:p:keep")
	wantText(t, e.edit(), "✅ Место возвращено", "Войдёт в следующую оплату: 1")
	// Доступ всё это время не менялся: два места оплачены.
	e.press(100, "d")
	wantText(t, e.edit(), "0 из 7", "Не войдёт в следующую оплату: 1")
}

// Место кончается раньше подписки (за друга добавили месяц) — его предлагают
// продлить, и платит человек только за недостающий срок.
func TestExtendPlaces(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 50)
	e.place(100, 20, true)
	for i := range 6 {
		e.device(100, i+1, "Phone", "active")
	}
	e.press(100, "d:a")
	r := e.edit()
	if got := labels(t, r); !contains(got, "⏳ Продлить места — 29 ₽=d:a:ext") {
		t.Fatalf("buttons %v in\n%s", got, r.Params["text"])
	}
	e.press(100, "d:a:ext")
	wantText(t, e.ft.last(t), "Продление мест для устройств: 1", "29 ₽")
	e.say(100, "u", btnPayMethodYooKassa)
	if m := e.pub.msgs[0]; m.Raw["extend"] != true || m.Raw["payment_provider"] != "yookassa" {
		t.Fatalf("command %+v", m.Raw)
	}
}

// Самый длинный список: сообщение и кнопки укладываются в пределы Telegram.
func TestLongestDeviceListFitsTelegram(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	for range 45 {
		e.place(100, 20, true)
	}
	for i := range 50 {
		e.device(100, i+1, strings.Repeat("Очень длинное название модели ", 4)[:120], "active")
	}
	for i := range 20 {
		e.device(100, 200+i, strings.Repeat("W", 64), "waiting")
	}
	for _, data := range []string{"d", "d:o", "d:a", "d:p"} {
		e.press(100, data)
		r := e.edit()
		if n := len([]rune(r.Params["text"])); n > 4096 {
			t.Errorf("%s: %d characters", data, n)
		}
		buttons := inlineButtons(t, r)
		if len(buttons) > 100 {
			t.Errorf("%s: %d buttons", data, len(buttons))
		}
		for _, b := range buttons {
			if len(b.Data) > 64 || len([]rune(b.Text)) > 64 {
				t.Errorf("%s: button %+v", data, b)
			}
		}
	}
	e.press(100, "d:o")
	if n := len(inlineButtons(t, e.edit())); n != 51 {
		t.Errorf("a button for every device: %d", n)
	}
}

// Больше десяти отключений в сутки — карусель чужих телефонов, а не свои.
func TestDisconnectLimitInTheBot(t *testing.T) {
	e := newDBEnv(t)
	e.paid(100, 20)
	for i := range 10 {
		e.press(100, fmt.Sprintf("d:o:%d", e.device(100, i+1, "Phone", "active")))
	}
	id := e.device(100, 11, "Phone", "active")
	e.press(100, fmt.Sprintf("d:o:%d", id))
	wantText(t, e.edit(), "не больше 10 раз в сутки")
	if n := e.count(`SELECT count(*) FROM subscription_devices WHERE id=$1 AND status='active'`, id); n != 1 {
		t.Fatal("the 11th device was disconnected")
	}
}

// Откуда пришёл человек: первый приход записывается один раз и не меняется.
func TestSourcesInTheBot(t *testing.T) {
	e := newDBEnv(t)
	source := func(id int64) (out string) {
		if err := e.pool.QueryRow(context.Background(), `
			SELECT string_agg(kind || ':' || source || CASE WHEN is_first THEN '!' ELSE '' END, ' ' ORDER BY id)
			FROM account_sources WHERE account_id=$1`, id).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	e.say(1, "a", "/start s_TG-Channel")
	e.say(1, "a", btnMainMenu)
	e.say(1, "a", "/start")
	e.say(2, "b", "/start")
	e.say(3, "c", "привет")
	e.say(4, "d", "/start ref_abcdefgh")
	e.say(2, "b", "/start vk_ads") // уже знакомый человек пришёл по метке
	e.say(2, "b", "/start vk_ads")
	e.say(5, "e", "/start s_<script>")
	web := e.webAccount("a@b.ru", 6)
	e.say(6, "f", "/start s_late")
	for id, want := range map[int64]string{
		1: "link:tg-channel!", 2: "direct:! link:vk_ads", 3: "direct:!", 4: "referral:abcdefgh!", 5: "direct:!",
		web: "link:late!",
	} {
		if got := source(id); got != want {
			t.Errorf("account %d: %q, want %q", id, got, want)
		}
	}
	if n := e.count(`SELECT touches FROM account_sources WHERE account_id=2 AND kind='link'`); n != 2 {
		t.Errorf("touches %d", n)
	}
	// Выдуманными метками таблицу не раздуть.
	for i := range 40 {
		e.say(2, "b", fmt.Sprintf("/start s_x%d", i))
	}
	if n := e.count(`SELECT count(*) FROM account_sources WHERE account_id=2`); n != 20 {
		t.Errorf("rows of one account: %d", n)
	}
}
