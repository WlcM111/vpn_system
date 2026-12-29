// Package clients — единый каталог приложений для бота и сайта: где скачать,
// в каких магазинах приложение есть и как передать ему подписку.
//
// Ссылки и схемы проверены по первоисточникам 29.12.2026: магазины — через
// карточки и API App Store для России, США и Казахстана, Google Play — для
// России; схемы — по документации и по самим официальным сборкам. Таблица
// проверок — docs/clients.md. Меняя запись, обновите и её.
package clients

import (
	"net/url"
	"os"
	"slices"
	"strings"
)

// CheckedAt — дата последней сверки каталога с магазинами и документацией.
const CheckedAt = "29.12.2026"

// Platform — устройство пользователя.
type Platform string

const (
	IOS     Platform = "ios"
	Android Platform = "android"
	Windows Platform = "windows"
	MacOS   Platform = "macos"
	Linux   Platform = "linux"
)

// Platforms — порядок показа.
var Platforms = []struct {
	ID    Platform `json:"id"`
	Title string   `json:"title"`
}{
	{IOS, "iPhone или iPad"},
	{Android, "Android"},
	{Windows, "Windows"},
	{MacOS, "Mac"},
	{Linux, "Linux"},
}

// ParsePlatform проверяет значение из запроса или кнопки.
func ParsePlatform(s string) (Platform, bool) {
	for _, p := range Platforms {
		if string(p.ID) == s {
			return p.ID, true
		}
	}
	return "", false
}

// App — приложение и способ передать ему подписку.
type App struct {
	Key  string `json:"key"`
	Name string `json:"name"`
	// scheme — приставка ссылки, которая открывает приложение и предлагает
	// добавить подписку. Пусто — подтверждённой схемы нет, импорт вручную.
	scheme string
	// encode — схема ждёт адрес, закодированный целиком.
	encode bool
	// unlinked — где официальная сборка не регистрирует свою схему в системе:
	// ссылка из браузера её не откроет, импорт вручную.
	unlinked []Platform
	// Manual — шаги импорта, если ссылка из браузера не сработала.
	Manual []string `json:"manual"`
}

// Схемы импорта и их источники:
//
//	v2RAGE    https://v2rage.com/docs/ — v2rage://import?url=<адрес целиком>
//	INCY      https://docs.incy.cc/deep-links/ — incy://add/<адрес>
//	v2RayTun  https://docs.v2raytun.com/deep-link — v2raytun://import/<адрес>
//	Happ      документация подтверждает импорт подписки диплинком, но вид ссылки
//	          не публикует; happ://add/<адрес> использует страница подписки
//	          Remnawave (github.com/remnawave/subscription-page, app-config.json).
//	          Сборки для Android, Windows и Mac эту схему регистрируют, а пакет
//	          для Linux (4.8.17) — нет
//	Streisand описания схемы у разработчика нет; streisand://import/<адрес>
//	          используют страница подписки Remnawave (тот же app-config.json) и
//	          документация панели Marzban. На Mac это то же приложение, что и на
//	          iPhone
var apps = map[string]App{
	"v2rage": {
		Key: "v2rage", Name: "v2RAGE", scheme: "v2rage://import?url=", encode: true,
		Manual: []string{
			"Откройте v2RAGE и перейдите в «Настройки» → «Импорт подписки» (Settings → Import Subscription).",
			"Нажмите «Вставить» (Paste), затем «Импорт» (Import).",
			"Выберите сервер в списке и включите подключение.",
		},
	},
	"incy": {
		Key: "incy", Name: "INCY", scheme: "incy://add/",
		Manual: []string{
			"Откройте INCY и нажмите «+».",
			"Выберите добавление подписки из буфера обмена и подтвердите.",
			"Выберите сервер и нажмите кнопку подключения.",
		},
	},
	"happ": {
		Key: "happ", Name: "Happ", scheme: "happ://add/", unlinked: []Platform{Linux},
		Manual: []string{
			"Откройте Happ и нажмите «+» в правом верхнем углу.",
			"Выберите «Добавить из буфера обмена».",
			"Выберите сервер и нажмите кнопку подключения.",
		},
	},
	"v2raytun": {
		Key: "v2raytun", Name: "v2RayTun", scheme: "v2raytun://import/",
		Manual: []string{
			"Откройте v2RayTun и нажмите «+».",
			"Выберите импорт из буфера обмена.",
			"Выберите сервер и нажмите кнопку подключения.",
		},
	},
	"streisand": {
		Key: "streisand", Name: "Streisand", scheme: "streisand://import/",
		Manual: []string{
			"Откройте Streisand и нажмите «+».",
			"Выберите импорт из буфера обмена (Import from Clipboard).",
			"Выберите сервер и включите подключение.",
		},
	},
}

// Lookup находит приложение по ключу.
func Lookup(key string) (App, bool) {
	a, ok := apps[key]
	return a, ok
}

// DirectImport — на этой платформе ссылка открывает приложение и передаёт ему
// подписку.
func (a App) DirectImport(p Platform) bool { return a.scheme != "" && !slices.Contains(a.unlinked, p) }

// SubscriptionURL добавляет к ссылке подписки подсказку о приложении: сервер
// выдаёт под него формат маршрутизации и параметры профилей.
func (a App) SubscriptionURL(link string) string { return link + "?c=" + a.Key }

// ImportURL — ссылка, которая открывает приложение и передаёт ему подписку.
// Пустая строка — только ручной импорт.
func (a App) ImportURL(p Platform, link string) string {
	if !a.DirectImport(p) {
		return ""
	}
	sub := a.SubscriptionURL(link)
	if a.encode {
		sub = url.QueryEscape(sub)
	}
	return a.scheme + sub
}

// Offer — приложение на конкретной платформе.
type Offer struct {
	App string `json:"app"`
	// InstallURL — карточка официального магазина или сайт разработчика. Пусто —
	// скачать приложение сейчас негде, но тем, у кого оно есть, оно подходит.
	InstallURL string `json:"install_url,omitempty"`
	// Store — что откроется: «App Store», «Google Play», «сайт разработчика».
	Store string `json:"store"`
	// Recommended — предлагается первым.
	Recommended bool `json:"recommended,omitempty"`
	// ForeignStore — в российском App Store приложения нет, нужен Аккаунт
	// Apple другой страны.
	ForeignStore bool `json:"foreign_store,omitempty"`
	// Note — условие доступности или особенность.
	Note string `json:"note,omitempty"`
}

const (
	storeApple  = "App Store"
	storeGoogle = "Google Play"
	storeSite   = "Сайт разработчика"
	storeNone   = "Если уже установлено"

	noteForeign = "В российском App Store приложения нет. Есть в США и Казахстане, в остальных странах\u00a0— проверьте по ссылке."
	// noteGone — из App Store приложение убрали, другого места загрузки у
	// разработчика нет. У тех, кто его установил, оно остаётся.
	noteGone = "В App Store приложения сейчас нет. Подойдёт, если v2RayTun у вас уже установлен."
)

// Offers возвращает приложения для платформы в порядке показа. Адреса сайтов
// для компьютеров можно заменить через APP_LINK_* (как и раньше в боте).
func Offers(p Platform) []Offer {
	happ := siteLink("APP_LINK_HAPP", "https://www.happ.su/main")
	incy := siteLink("APP_LINK_INCY", "https://incy.cc/")
	v2raytun := siteLink("APP_LINK_V2RAYTUN", "https://v2raytun.com/")
	streisand := siteLink("APP_LINK_STREISAND", "https://streisandapp.com/")

	switch p {
	case IOS:
		return []Offer{
			{App: "v2rage", Store: storeApple, Recommended: true,
				InstallURL: "https://apps.apple.com/ru/app/v2rage/id6761075402?l=en-GB",
				Note:       "Есть в российском App Store. Нужна iOS\u00a016.6 или новее."},
			{App: "happ", Store: storeApple, ForeignStore: true, Note: noteForeign,
				InstallURL: "https://apps.apple.com/us/app/happ-proxy-utility/id6504287215"},
			{App: "incy", Store: storeApple, ForeignStore: true, Note: noteForeign,
				InstallURL: "https://apps.apple.com/us/app/incy/id6756943388"},
			{App: "streisand", Store: storeApple, ForeignStore: true, Note: noteForeign,
				InstallURL: "https://apps.apple.com/us/app/streisand/id6450534064"},
			{App: "v2raytun", Store: storeNone, Note: noteGone},
		}
	case Android:
		return []Offer{
			{App: "incy", Store: storeGoogle, Recommended: true,
				InstallURL: "https://play.google.com/store/apps/details?id=llc.itdev.incy"},
			{App: "v2raytun", Store: storeGoogle,
				InstallURL: "https://play.google.com/store/apps/details?id=com.v2raytun.android"},
			{App: "happ", Store: storeSite, InstallURL: happ,
				Note: "В Google Play приложения сейчас нет. На сайте разработчика выберите Android → APK."},
		}
	case Windows:
		return []Offer{
			{App: "happ", Store: storeSite, InstallURL: happ, Recommended: true},
			{App: "incy", Store: storeSite, InstallURL: incy},
			{App: "v2raytun", Store: storeSite, InstallURL: v2raytun},
		}
	case MacOS:
		return []Offer{
			{App: "happ", Store: storeSite, InstallURL: happ, Recommended: true},
			{App: "incy", Store: storeSite, InstallURL: incy},
			{App: "streisand", Store: storeSite, InstallURL: streisand,
				Note: "Нужен Mac с процессором Apple (M1 или новее). Ставится из App Store, но в российском приложения нет."},
			{App: "v2raytun", Store: storeNone, Note: noteGone},
		}
	case Linux:
		return []Offer{
			{App: "incy", Store: storeSite, InstallURL: incy, Recommended: true},
			{App: "happ", Store: storeSite, InstallURL: happ,
				Note: "На Linux браузер не открывает Happ сам: подписку нужно добавить вручную."},
		}
	}
	return nil
}

// FindOffer возвращает предложение приложения для платформы.
func FindOffer(p Platform, app string) (Offer, bool) {
	for _, o := range Offers(p) {
		if o.App == app {
			return o, true
		}
	}
	return Offer{}, false
}

// siteLink принимает из окружения только https-адрес: ссылка попадает в
// разметку сообщений и на страницу.
func siteLink(envKey, fallback string) string {
	v := strings.TrimSpace(os.Getenv(envKey))
	u, err := url.Parse(v)
	if v == "" || err != nil || u.Scheme != "https" || u.Host == "" || strings.ContainsAny(v, " ()[]<>\"'`") {
		return fallback
	}
	return v
}

// RegionGuide — смена страны Аккаунта Apple, чтобы загрузить Happ, INCY или
// Streisand. Названия пунктов сверены с https://support.apple.com/ru-ru/118283
// (страница от 21.09.2026).
type RegionGuide struct {
	Source string   `json:"source"`
	Before []string `json:"before"`
	Steps  []string `json:"steps"`
	After  []string `json:"after"`
	Avoid  string   `json:"avoid"`
}

// AppleRegionGuide возвращает инструкцию для бота и сайта.
func AppleRegionGuide() RegionGuide {
	return RegionGuide{
		Source: "https://support.apple.com/ru-ru/118283",
		Avoid: "Менять страну необязательно: v2RAGE есть в российском App Store и подходит для House VPN. " +
			"Смена страны нужна, только если вы хотите именно Happ, INCY или Streisand.",
		Before: []string{
			"Потратьте остаток на счёте Аккаунта Apple. Если он меньше цены любого товара, обратитесь в поддержку Apple.",
			"Отмените подписки, которые мешают смене страны, и дождитесь окончания оплаченного срока.",
			"Дождитесь завершения предзаказов, проката фильмов, сезонных абонементов и возвратов.",
			"Если вы состоите в группе «Семейного доступа», Apple может не разрешить смену страны, пока вы из неё не выйдете.",
			"Приготовьте способ оплаты и адрес для новой страны: Apple может их запросить. Указывайте только настоящие данные.",
			"Скачайте заранее то, что понадобится: в другой стране часть приложений и покупок может быть недоступна.",
		},
		Steps: []string{
			"Откройте «Настройки» и нажмите своё имя.",
			"Выберите «Медиаматериалы и покупки» и войдите в Аккаунт Apple, если система попросит.",
			"Нажмите «Страна/регион» и выберите новую страну, затем «Продолжить».",
			"Прочитайте условия и нажмите «Принимаю».",
			"Выберите способ оплаты, введите платёжные данные и адрес, затем нажмите «Готово».",
		},
		After: []string{
			"Вернитесь сюда и откройте ссылку на приложение ещё раз: в App Store появится кнопка загрузки.",
			"После установки нажмите «Подключить»\u00a0— подписка добавится в приложение.",
		},
	}
}
