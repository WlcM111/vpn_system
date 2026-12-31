package vpn_orchestrator

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"vpn-platform/internal/devices"
)

// ============================================================================
// Ответы вместо списка серверов: подписка закончилась, ссылка сменилась,
// устройству не положен доступ.
//
// Ответ для истёкшей подписки.
//
// Раньше отдавали 403 «subscription is not active»: клиент показывал ошибку
// обновления, а нерабочие конфиги оставались в списке — для пользователя это
// выглядело как поломка сервиса.
//
// Теперь отдаём 200 с ПУСТЫМ списком серверов и объяснением. Клиент очищает
// список и показывает сообщение со ссылкой на бота.
//
// Параметры взяты из документации Happ (dev-docs/app-management):
//   announce             — текст объявления, до 200 символов, plain или base64
//   support-url          — кнопка поддержки (для Telegram-ссылки своя иконка)
//   profile-title        — название подписки, до 25 символов
//   subscription-userinfo — строка статуса с датой истечения
//
// sub-expire / sub-expire-button-link относятся к расширенным параметрам и
// требуют Provider ID. Отдаём их на будущее: без Provider ID клиент их просто
// игнорирует, а при его появлении заработает системный баннер с кнопкой
// «Продлить» без единой правки кода.
// ============================================================================

const (
	expiredProfileTitle = "House VPN — подписка истекла"

	// Лимит Happ на длину announce.
	announceMaxLen = 200
)

// expiredAnnounceText — сообщение, которое увидит пользователь.
// Держим в пределах 200 символов и без разметки: часть клиентов показывает
// текст как есть.
func expiredAnnounceText() string {
	return "Ваша подписка завершилась 💚 Чтобы снова пользоваться VPN, откройте " +
		"бота и продлите подписку — это займёт пару касаний. Будем рады видеть вас снова!"
}

// botLink возвращает ссылку на бота для кнопки поддержки.
func botLink() string {
	if v := strings.TrimSpace(os.Getenv("SUBSCRIPTION_RENEW_URL")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("SUPPORT_TELEGRAM")); v != "" {
		return "https://t.me/" + strings.TrimPrefix(v, "@")
	}
	return "https://t.me/vpn_house_bot"
}

// encodeAnnounce кодирует текст в формат, который Happ принимает для announce.
// Base64 используется, чтобы кириллица в HTTP-заголовке не ломалась: заголовки
// обязаны быть ASCII.
func encodeAnnounce(text string) string {
	r := []rune(text)
	if len(r) > announceMaxLen {
		r = r[:announceMaxLen]
	}
	return "base64:" + base64.StdEncoding.EncodeToString([]byte(string(r)))
}

// notice — ответ приложению вместо списка серверов.
type notice struct {
	// Title — имя подписки, Announce — объявление над списком (до 200 символов),
	// Lines — строки, которые видны вместо серверов.
	Title    string
	Announce string
	Lines    []string
	// Expired — подписка закончилась: приложение покажет это в строке статуса.
	Expired bool
	// Refresh — через сколько часов приложению обновиться самому.
	Refresh int
	// Headers — заголовки, по которым причину узнают сами приложения.
	Headers map[string]string
}

// writeExpiredSubscription отдаёт ответ для истёкшей подписки.
func writeExpiredSubscription(w http.ResponseWriter, feedFormat string) {
	renew := botLink()
	writeNotice(w, feedFormat, notice{
		Title:    expiredProfileTitle,
		Announce: expiredAnnounceText(),
		Lines: []string{
			"⛔ Ваша Подписка закончилась. Рады, что вы были с нами. Всегда можно продлить. самые низкие цены!",
			"👉 Продлить: t.me/vpn_house_bot",
		},
		Expired: true,
		Refresh: 6,
		Headers: map[string]string{"Sub-Expire": "1", "Sub-Expire-Button-Link": renew},
	})
}

// writeNotice отдаёт объяснение вместо серверов. Статус 200 — намеренно: при 4xx
// клиент считает обновление неуспешным и оставляет старые конфиги.
func writeNotice(w http.ResponseWriter, feedFormat string, n notice) {
	announce := encodeAnnounce(n.Announce)
	link := botLink()
	// Срок в прошлом: строка статуса в приложении покажет, что подписка истекла.
	userinfo := ""
	if n.Expired {
		userinfo = fmt.Sprintf("upload=0; download=0; total=0; expire=%d", time.Now().Add(-time.Hour).Unix())
	}

	// Тело подписки: те же параметры строками с '#'. Документация Happ
	// допускает оба способа доставки, а часть клиентов надёжнее читает тело.
	// Ссылок на серверы нет — список у пользователя очистится.
	// Клиенты, получившие подписку БЕЗ единого валидного конфига, считают её
	// невалидной и прекращают разбор — до заголовка announce дело не доходит
	// (в Streisand это прямо видно по ошибке "Subscription does not contain
	// valid configuration"). Поэтому кладём записи-заглушки: подключиться по
	// ним нельзя (адрес 127.0.0.1), но их НАЗВАНИЯ показывают все клиенты без
	// исключения — так сообщение видит и Happ, и Incy, и v2RayTun, и Streisand,
	// и Hiddify.
	placeholder := func(name string) string {
		return "vless://00000000-0000-0000-0000-000000000000@127.0.0.1:1" +
			"?type=tcp&security=none&encryption=none#" + escapeFragment(name)
	}

	lines := []string{
		"#profile-title: " + n.Title,
		"#announce: " + announce,
		"#support-url: " + link,
		"#profile-web-page-url: " + link,
	}
	if n.Expired {
		lines = append(lines, "#subscription-userinfo: "+userinfo, "#sub-expire: 1", "#sub-expire-button-link: "+link)
	}
	for _, name := range n.Lines {
		lines = append(lines, placeholder(name))
	}
	body := strings.Join(append(lines, ""), "\n")
	if feedFormat == "base64" {
		body = base64.StdEncoding.EncodeToString([]byte(body))
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	// HTTP-заголовки обязаны быть ASCII: кириллица в них превращается в
	// мусор при чтении клиентом. Формат base64 для profile-title описан
	// в документации Happ и используется панелями (3x-ui и другими).
	w.Header().Set("Profile-Title", encodeProfileTitle(n.Title))
	w.Header().Set("Profile-Update-Interval", strconv.Itoa(n.Refresh))
	w.Header().Set("Announce", announce)
	w.Header().Set("Support-Url", link)
	w.Header().Set("Profile-Web-Page-Url", link)
	if userinfo != "" {
		w.Header().Set("Subscription-Userinfo", userinfo)
	}
	for name, value := range n.Headers {
		w.Header().Set(name, value)
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(body))
}

// unknownLinkNotice — ссылку перевыпустили, или в ней ошибка.
func unknownLinkNotice() notice {
	return notice{
		Title:    "House VPN: новая ссылка",
		Announce: "Эта ссылка больше не действует. Возьмите новую в боте @vpn_house_bot или в личном кабинете на сайте и добавьте её в приложение вместо этой.",
		Lines:    []string{"⛔ Эта ссылка больше не действует", "👉 Новая ссылка: t.me/vpn_house_bot"},
		Refresh:  6,
	}
}

// refusalNotice объясняет, почему устройству не выдан доступ и что сделать.
//
// Заголовки x-hwid-* — общепринятые: по ним v2RayTun и v2RAGE показывают своё
// предупреждение (источники — docs/devices.md).
func refusalNotice(r *deviceRefusal) notice {
	n := notice{Refresh: 1, Headers: map[string]string{"X-Hwid-Active": "true"}}
	switch r.Verdict {
	case devices.VerdictBlocked:
		n.Title = "House VPN: отключено"
		n.Announce = "Это устройство отключено от подписки. Вернуть его можно в боте @vpn_house_bot в разделе «Управление устройствами» или в личном кабинете на сайте."
		n.Lines = []string{"⛔ Устройство отключено от подписки", "👉 Вернуть: t.me/vpn_house_bot"}
	case devices.VerdictNoID:
		n.Title = "House VPN: нет номера"
		n.Announce = "Приложение не передало номер устройства (HWID), поэтому доступ не выдан. Обновите приложение и включите в нём HWID. Подходят Happ, INCY, v2RayTun и v2RAGE."
		n.Lines = []string{"⛔ Приложение не передало номер устройства", "👉 Обновите его или возьмите другое: t.me/vpn_house_bot"}
		n.Headers["X-Hwid-Not-Supported"] = "true"
	case devices.VerdictTrialUsed:
		n.Title = "House VPN: нужен тариф"
		n.Announce = "Пробный период на этом устройстве уже был. Чтобы пользоваться VPN, оформите подписку в боте @vpn_house_bot или на сайте, а затем обновите её здесь."
		n.Lines = []string{"⛔ Пробный период на этом устройстве уже был", "👉 Оформить подписку: t.me/vpn_house_bot"}
	default:
		n.Title = "House VPN: мест нет"
		n.Announce = fmt.Sprintf("Все места для устройств заняты: %d из %d. Отключите лишнее устройство или добавьте место в боте @vpn_house_bot или на сайте, затем обновите подписку здесь.", r.Active, r.Limit)
		n.Lines = []string{
			fmt.Sprintf("⛔ Все места для устройств заняты: %d из %d", r.Active, r.Limit),
			"👉 Освободить или добавить место: t.me/vpn_house_bot",
			"🔄 Затем обновите подписку здесь",
		}
		n.Headers["X-Hwid-Max-Devices-Reached"] = "true"
		n.Headers["X-Hwid-Limit"] = "true"
	}
	return n
}
