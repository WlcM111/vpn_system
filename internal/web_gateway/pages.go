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
	"time"

	"vpn-platform/internal/clients"
	"vpn-platform/internal/legal"
	"vpn-platform/internal/plans"
)

// ============================================================================
// Страницы. Сборка фронтенда (web/dist) читается в память при запуске: сервис
// отдаёт только то, что в ней есть, и не обращается к диску по адресу из
// запроса.
//
//	dist/pages/<имя>.html  готовая разметка публичных страниц и оболочка
//	                       кабинета (app.html); в них сервер подставляет
//	                       настройки: цены, контакты, каталог приложений
//	dist/assets/…          файлы с хешем в имени — кешируются навсегда
//	dist/…                 значки, шрифты, robots.txt
// ============================================================================

type asset struct {
	body, gzip, brotli []byte
	contentType        string
	immutable          bool
}

type pages struct {
	assets map[string]*asset
	// html — страницы по адресу: "/", "/login", "/legal/offer".
	html map[string]*asset
	// slashed — тот же адрес с косой чертой на конце → сам адрес.
	slashed  map[string]string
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
	// FriendRule — условие реферальной программы одной фразой.
	FriendRule  string                           `json:"friend_rule"`
	Platforms   any                              `json:"platforms"`
	Offers      map[clients.Platform][]offerView `json:"offers"`
	Apps        map[string]clients.App           `json:"apps"`
	RegionGuide clients.RegionGuide              `json:"region_guide"`
	CheckedAt   string                           `json:"checked_at"`
	Legal       []legalLink                      `json:"legal"`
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
		Bot: cfg.BotUsername, FriendRule: friendRule(cfg.UsersPerMonth),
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
			out.Offers[p.ID] = append(out.Offers[p.ID], offerView{Offer: o, Direct: app.DirectImport()})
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
	cabinetPages = []string{"/app", "/app/connect", "/app/plans", "/app/history", "/app/friends", "/app/settings"}
)

func loadPages(cfg Config) (*pages, error) {
	p := &pages{assets: map[string]*asset{}, html: map[string]*asset{}, slashed: map[string]string{}}
	root := os.DirFS(cfg.StaticDir)
	raw := map[string][]byte{}
	err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		body, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		if page, ok := strings.CutPrefix(name, "pages/"); ok {
			raw[strings.TrimSuffix(page, ".html")] = body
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

	config := newPageConfig(cfg)
	render := func(name string, doc *legal.Document) (*asset, error) {
		body, ok := raw[name]
		if !ok {
			return nil, fmt.Errorf("site build has no page %q in %s", name, cfg.StaticDir)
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
	for url, name := range publicPages {
		if p.html[url], err = render(name, nil); err != nil {
			return nil, err
		}
	}
	for _, d := range legal.Documents {
		if p.html["/legal/"+d.Key], err = render("legal", &d); err != nil {
			return nil, err
		}
	}
	if p.shell, err = render("app", nil); err != nil {
		return nil, err
	}
	for _, url := range cabinetPages {
		p.html[url] = p.shell
	}
	for url := range p.html {
		if url != "/" {
			p.slashed[url+"/"] = url
		}
	}
	if p.notFound, err = render("404", nil); err != nil {
		return nil, err
	}
	return p, nil
}

// fillPage подставляет настройки в готовую разметку. Метки {{имя}} ставит
// сборка; браузер получает те же значения в JSON, поэтому разметка сервера и
// интерфейса совпадает.
func fillPage(body []byte, config pageConfig, doc *legal.Document) ([]byte, error) {
	data := map[string]any{"config": config}
	values := map[string]string{
		"bot": config.Bot, "friend_rule": config.FriendRule,
		"support_email": config.Support.Email, "support_telegram": config.Support.Telegram,
	}
	for _, p := range config.Plans {
		values["price:"+string(p.Code)], values["month:"+string(p.Code)] = p.PriceRUB, p.MonthRUB
	}
	for platform, offers := range config.Offers {
		for _, o := range offers {
			values["install:"+string(platform)+":"+o.App] = o.InstallURL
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
	body, status := p.html[url], http.StatusOK
	if body == nil && strings.HasPrefix(url, "/app/pay/") && strings.Count(url, "/") == 3 {
		body = p.shell
	}
	if body == nil {
		body, status = p.notFound, http.StatusNotFound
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
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(a.encoded(r, h)))
}
