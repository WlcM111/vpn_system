package web_gateway

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"html"
	"io/fs"
	"math"
	"mime"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"vpn-platform/internal/clients"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/legal"
	"vpn-platform/internal/plans"
	"vpn-platform/internal/promo"
)

// ============================================================================
// Страницы. Сборка фронтенда (web/dist) читается в память при запуске: сервис
// отдаёт только то, что в ней есть, и не обращается к диску по адресу из
// запроса.
//
//	dist/pages/<имя>.html  готовая разметка публичных страниц и оболочка
//	                       кабинета (app.html); в них сервер подставляет
//	                       настройки: цены, контакты, каталог приложений
//	dist/pages/promo/…     те же страницы для времени, когда действует акция
//	dist/assets/…          файлы с хешем в имени — кешируются навсегда
//	dist/…                 значки, шрифты, robots.txt
// ============================================================================

// mailLogo — логотип для писем с кодами. Его показывает почта, а не сайт, поэтому
// загружать его можно с чужих страниц.
const mailLogo = "/logo-mail.png"

type asset struct {
	body, gzip, brotli []byte
	contentType        string
	immutable          bool
}

type pages struct {
	assets map[string]*asset
	// raw — разметка из сборки, до подстановки настроек.
	raw    map[string][]byte
	config pageConfig
	// slashed — адрес с косой чертой на конце → сам адрес.
	slashed map[string]string
	// ready — собранные страницы. Когда начинается, меняется или заканчивается
	// акция, они собираются заново и заменяются целиком (show).
	ready atomic.Pointer[readyPages]
}

type readyPages struct {
	// html — страницы по адресу: "/", "/login", "/legal/offer".
	html     map[string]*asset
	shell    *asset
	notFound *asset
}

// pageConfig — то, что интерфейсу нужно знать сразу. Секретов здесь быть не
// может: содержимое видно любому посетителю.
type pageConfig struct {
	Plans   []planView `json:"plans"`
	Bot     string     `json:"bot"`
	Support struct {
		Email    string `json:"email"`
		Telegram string `json:"telegram"`
	} `json:"support"`
	// FriendRule — условие реферальной программы одной фразой, DeviceRule — сколько
	// устройств можно подключить и сколько стоит следующее.
	FriendRule  string                           `json:"friend_rule"`
	DeviceRule  string                           `json:"device_rule"`
	Platforms   any                              `json:"platforms"`
	Offers      map[clients.Platform][]offerView `json:"offers"`
	Apps        map[string]clients.App           `json:"apps"`
	RegionGuide clients.RegionGuide              `json:"region_guide"`
	CheckedAt   string                           `json:"checked_at"`
	Legal       []legalLink                      `json:"legal"`
	// Promo — действующая акция; нет — nil.
	Promo *promoView `json:"promo,omitempty"`
}

// promoView — бонус за покупку, каким его показывают до оплаты.
type promoView struct {
	Title string `json:"title"`
	// Offer и Until — готовые фразы: «30 дней в подарок к любой покупке», «до
	// 3 января включительно».
	Offer  string    `json:"offer"`
	Until  string    `json:"until"`
	Note   string    `json:"note"`
	EndsAt time.Time `json:"ends_at"`
	// Days — сколько дней добавляется к каждому тарифу.
	Days map[kafkacontracts.PlanCode]int `json:"days"`
}

func newPromoView(p *promo.Promo) *promoView {
	if p == nil {
		return nil
	}
	v := &promoView{Title: p.Title, Offer: p.Offer(), Until: p.Until(), Note: p.Note(),
		EndsAt: p.EndsAt.UTC(), Days: map[kafkacontracts.PlanCode]int{}}
	for _, plan := range plans.All() {
		v.Days[plan.Code] = p.Days(plan.Code)
	}
	return v
}

type planView struct {
	plans.Plan
	// MonthRUB — сколько выходит за 30 дней, с округлением вверх.
	MonthRUB string `json:"month_rub"`
}

func friendRule(users int) string {
	// Неразрывный пробел: тире не должно начинать строку.
	const reward = " платную подписку по вашей ссылке\u00a0— вам месяц бесплатно."
	if users == 1 {
		return "Друг оформил" + reward
	}
	word := " друзей оформили"
	if tens := users % 100; users%10 == 1 && tens != 11 {
		word = " друг оформил"
	} else if users%10 >= 2 && users%10 <= 4 && (tens < 12 || tens > 14) {
		word = " друга оформили"
	}
	return strconv.Itoa(users) + word + reward
}

func deviceRule(p devices.Pricing) string {
	if !devices.LimitEnabled() {
		return "Число устройств не ограничено."
	}
	return strconv.Itoa(devices.Included) + "\u00a0устройств входит в\u00a0любой тариф и\u00a0в\u00a0пробный период. Каждое следующее\u00a0— к\u00a0платной подписке, +" +
		strings.ReplaceAll(p.Rate(), " ", "\u00a0") + "."
}

func monthPrice(p plans.Plan) string {
	v, err := strconv.ParseFloat(p.PriceRUB, 64)
	if err != nil || p.Days <= 0 {
		return ""
	}
	return strconv.Itoa(int(math.Ceil(v / float64(p.Days) * 30)))
}

type offerView struct {
	clients.Offer
	Direct bool `json:"direct"`
}

type legalLink struct {
	Key   string `json:"key"`
	Title string `json:"title"`
}

func newPageConfig(cfg Config) pageConfig {
	out := pageConfig{
		Bot: cfg.BotUsername, FriendRule: friendRule(cfg.UsersPerMonth), DeviceRule: deviceRule(cfg.PlacePricing),
		Platforms: clients.Platforms, RegionGuide: clients.AppleRegionGuide(), CheckedAt: clients.CheckedAt,
		Offers: map[clients.Platform][]offerView{}, Apps: map[string]clients.App{},
	}
	out.Support.Email, out.Support.Telegram = cfg.SupportEmail, cfg.SupportTelegram
	for _, p := range plans.All() {
		out.Plans = append(out.Plans, planView{Plan: p, MonthRUB: monthPrice(p)})
	}
	for _, p := range clients.Platforms {
		for _, o := range clients.Offers(p.ID) {
			app, _ := clients.Lookup(o.App)
			out.Offers[p.ID] = append(out.Offers[p.ID], offerView{Offer: o, Direct: app.DirectImport(p.ID)})
			out.Apps[o.App] = app
		}
	}
	for _, d := range legal.Documents {
		out.Legal = append(out.Legal, legalLink{Key: d.Key, Title: d.Title})
	}
	return out
}

// routes — адреса, которые открываются напрямую. Остальное — 404.
var (
	publicPages = map[string]string{
		"/": "home", "/login": "login", "/help": "help", "/help/apple-region": "apple-region", "/connect": "connect",
	}
	cabinetPages = []string{"/app", "/app/connect", "/app/devices", "/app/plans", "/app/history", "/app/friends", "/app/settings"}
)

func loadPages(cfg Config) (*pages, error) {
	p := &pages{assets: map[string]*asset{}, raw: map[string][]byte{}, slashed: map[string]string{}, config: newPageConfig(cfg)}
	root := os.DirFS(cfg.StaticDir)
	err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		body, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		if page, ok := strings.CutPrefix(name, "pages/"); ok {
			p.raw[strings.TrimSuffix(page, ".html")] = body
			return nil
		}
		base, enc := name, ""
		for _, ext := range []string{".gz", ".br"} {
			if strings.HasSuffix(name, ext) {
				base, enc = strings.TrimSuffix(name, ext), ext
			}
		}
		a := p.assets["/"+base]
		if a == nil {
			a = &asset{contentType: contentType(base), immutable: strings.HasPrefix(base, "assets/")}
			p.assets["/"+base] = a
		}
		switch enc {
		case ".gz":
			a.gzip = body
		case ".br":
			a.brotli = body
		default:
			a.body = body
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read site files from %s: %w", cfg.StaticDir, err)
	}

	if err := p.show(nil); err != nil {
		return nil, fmt.Errorf("site build in %s: %w", cfg.StaticDir, err)
	}
	for url := range p.ready.Load().html {
		if url != "/" {
			p.slashed[url+"/"] = url
		}
	}
	return p, nil
}

// show собирает страницы с акцией (nil — без неё) и начинает отдавать их.
func (p *pages) show(offer *promoView) error {
	config, dir := p.config, ""
	if config.Promo = offer; offer != nil {
		dir = "promo/"
	}
	render := func(name string, doc *legal.Document) (*asset, error) {
		body, ok := p.raw[dir+name]
		if !ok {
			return nil, fmt.Errorf("no page %q", dir+name)
		}
		body, err := fillPage(body, config, doc)
		if err != nil {
			return nil, err
		}
		var gz bytes.Buffer
		zw := gzip.NewWriter(&gz)
		_, _ = zw.Write(body)
		if err := zw.Close(); err != nil {
			return nil, err
		}
		return &asset{body: body, gzip: gz.Bytes(), contentType: "text/html; charset=utf-8"}, nil
	}
	next := &readyPages{html: map[string]*asset{}}
	var err error
	for url, name := range publicPages {
		if next.html[url], err = render(name, nil); err != nil {
			return err
		}
	}
	for _, d := range legal.Documents {
		if next.html["/legal/"+d.Key], err = render("legal", &d); err != nil {
			return err
		}
	}
	if next.shell, err = render("app", nil); err != nil {
		return err
	}
	for _, url := range cabinetPages {
		next.html[url] = next.shell
	}
	if next.notFound, err = render("404", nil); err != nil {
		return err
	}
	p.ready.Store(next)
	return nil
}

// fillPage подставляет настройки в готовую разметку. Метки {{имя}} ставит
// сборка; браузер получает те же значения в JSON, поэтому разметка сервера и
// интерфейса совпадает.
func fillPage(body []byte, config pageConfig, doc *legal.Document) ([]byte, error) {
	data := map[string]any{"config": config}
	values := map[string]string{
		"bot": config.Bot, "friend_rule": config.FriendRule, "device_rule": config.DeviceRule,
		"support_email": config.Support.Email, "support_telegram": config.Support.Telegram,
	}
	for _, p := range config.Plans {
		values["price:"+string(p.Code)], values["month:"+string(p.Code)] = p.PriceRUB, p.MonthRUB
	}
	for platform, offers := range config.Offers {
		for _, o := range offers {
			// Приложению без ссылки метка не нужна: кнопки «Установить» у него нет.
			values["install:"+string(platform)+":"+o.App] = o.InstallURL
		}
	}
	if offer := config.Promo; offer != nil {
		values["promo:title"], values["promo:offer"] = offer.Title, offer.Offer
		values["promo:until"], values["promo:note"] = offer.Until, offer.Note
		for code, days := range offer.Days {
			values["promo:"+string(code)] = strconv.Itoa(days)
		}
	}
	if doc != nil {
		view := legalView{Key: doc.Key, Title: doc.Title, HTML: legalHTML(doc.Text())}
		data["document"] = view
		values["document_title"], values["document_key"] = view.Title, view.Key
		body = bytes.ReplaceAll(body, []byte("{{document_html}}"), []byte(view.HTML))
	}
	for k, v := range values {
		body = bytes.ReplaceAll(body, []byte("{{"+k+"}}"), []byte(html.EscapeString(v)))
	}
	// В JSON экранируются <, > и &: значение не может закрыть тег script.
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	body = bytes.ReplaceAll(body, []byte("{{data}}"), raw)
	if i := bytes.Index(body, []byte("{{")); i >= 0 {
		return nil, fmt.Errorf("site page has an unknown placeholder near %q", body[i:min(i+40, len(body))])
	}
	return body, nil
}

func contentType(name string) string {
	switch path.Ext(name) {
	case ".js":
		return "text/javascript; charset=utf-8"
	case ".woff2":
		return "font/woff2"
	case ".webmanifest":
		return "application/manifest+json"
	}
	if t := mime.TypeByExtension(path.Ext(name)); t != "" {
		return t
	}
	return "application/octet-stream"
}

// exists сообщает, что по адресу открывается страница, а не файл и не ошибка.
func (p *pages) exists(url string) bool {
	return p.assets[url] == nil && (p.ready.Load().html[url] != nil || isOrderPage(url))
}

// isOrderPage — /app/pay/<номер заказа>.
func isOrderPage(url string) bool {
	return strings.HasPrefix(url, "/app/pay/") && strings.Count(url, "/") == 3
}

func (p *pages) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a := p.assets[r.URL.Path]; a != nil {
		a.serve(w, r)
		return
	}
	url := r.URL.Path
	// Один адрес у одной страницы. Переадресация — только на свои страницы: из
	// пути вида «/\example.com/» вышла бы ссылка на чужой сайт.
	if own := p.slashed[url]; own != "" {
		http.Redirect(w, r, own, http.StatusPermanentRedirect)
		return
	}
	ready := p.ready.Load()
	body, status := ready.html[url], http.StatusOK
	if body == nil && isOrderPage(url) {
		body = ready.shell
	}
	if body == nil {
		body, status = ready.notFound, http.StatusNotFound
	}
	h := w.Header()
	h.Set("Content-Type", body.contentType)
	h.Set("Vary", "Accept-Encoding")
	h.Set("Cache-Control", "no-cache")
	if strings.HasPrefix(url, "/app") || url == "/connect" {
		h.Set("Cache-Control", "no-store")
		h.Set("X-Robots-Tag", "noindex")
	}
	content := body.encoded(r, h)
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(content)
	}
}

// encoded выбирает сжатый вариант, если браузер его понимает.
func (a *asset) encoded(r *http.Request, h http.Header) []byte {
	accepts := r.Header.Get("Accept-Encoding")
	switch {
	case a.brotli != nil && strings.Contains(accepts, "br"):
		h.Set("Content-Encoding", "br")
		return a.brotli
	case a.gzip != nil && strings.Contains(accepts, "gzip"):
		h.Set("Content-Encoding", "gzip")
		return a.gzip
	}
	return a.body
}

func (a *asset) serve(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Type", a.contentType)
	h.Set("Vary", "Accept-Encoding")
	h.Set("Cache-Control", "public, max-age=3600")
	if a.immutable {
		h.Set("Cache-Control", "public, max-age=31536000, immutable")
	}
	if r.URL.Path == mailLogo {
		h.Set("Cross-Origin-Resource-Policy", "cross-origin")
	}
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(a.encoded(r, h)))
}
