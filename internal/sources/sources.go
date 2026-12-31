// Package sources — откуда приходят люди.
//
// Источник записывается только тогда, когда он известен точно: его назвала
// ссылка (метка владельца, личная ссылка друга, разметка utm_*) или браузер
// (сайт, с которого перешли). Остальное — «без метки»: Telegram источник перехода
// в бот не сообщает, а догадки в отчёте хуже пустой строки.
//
// Ответ на вопрос «откуда этот человек» — первый приход аккаунта (is_first). Он
// записывается один раз и потом не меняется. После объединения двух аккаунтов
// верен более ранний из них.
package sources

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"vpn-platform/internal/referrals"

	"github.com/jackc/pgx/v5/pgconn"
)

// Kind — чем известен источник.
type Kind string

const (
	// KindLink — ссылка с меткой: t.me/<бот>?start=s_<код> или <сайт>/?from=<код>.
	KindLink Kind = "link"
	// KindReferral — личная ссылка друга, Source — его код.
	KindReferral Kind = "referral"
	// KindUTM — рекламная разметка, Source — utm_source.
	KindUTM Kind = "utm"
	// KindSite — переход с другого сайта, Source — его адрес.
	KindSite Kind = "site"
	// KindDirect — без метки: поиск в Telegram, набранный или пересланный адрес.
	KindDirect Kind = "direct"
)

// Channel — куда пришёл человек.
type Channel string

const (
	Bot  Channel = "bot"
	Site Channel = "site"
)

// Touch — приход человека.
type Touch struct {
	Kind                              Kind
	Source, Medium, Campaign, Content string
	Channel                           Channel
	Page                              string
	At                                time.Time
}

const (
	// startPrefix — метка в ссылке на бота.
	startPrefix = "s_"
	// referralPrefix — личная ссылка друга на бота.
	referralPrefix = "ref_"
	// visitPrefix — переход с сайта: источник посетителя сайта (см. StartParam).
	visitPrefix = "v_"
	// maxStart — предел Telegram для параметра ссылки на бота.
	maxStart = 64
	maxValue = 64
	// maxPerAccount — сколько разных источников хранится об одном аккаунте.
	maxPerAccount = 20
)

var codeRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// ParseCode приводит метку к виду, в котором она хранится.
func ParseCode(s string) (string, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	return s, codeRe.MatchString(s)
}

// FromStart разбирает параметр ссылки на бота. Метка без приставки s_ тоже
// принимается: её легко забыть, а источник она называет.
func FromStart(arg string, at time.Time) Touch {
	t := Touch{Kind: KindDirect, Channel: Bot, At: at}
	arg = strings.TrimSpace(arg)
	if code, ok := strings.CutPrefix(arg, referralPrefix); ok {
		if referrals.ValidCode(code) {
			t.Kind, t.Source = KindReferral, code
		}
		return t
	}
	if packed, ok := strings.CutPrefix(arg, visitPrefix); ok {
		if visit, ok := unpack(packed); ok {
			visit.At = at
			return visit
		}
	}
	if code, ok := ParseCode(strings.TrimPrefix(arg, startPrefix)); ok {
		t.Kind, t.Source = KindLink, code
	}
	return t
}

// StartParam — параметр ссылки с сайта на бота: человек сначала пришёл на сайт, и
// источник у него — источник этого посещения. Приглашение друга при этом
// остаётся приглашением.
func (t Touch) StartParam() string {
	switch t.Kind {
	case KindReferral:
		return referralPrefix + t.Source
	case KindLink:
		return startPrefix + t.Source
	}
	letter := map[Kind]string{KindUTM: "u", KindSite: "h"}[t.Kind]
	if letter == "" {
		letter = "d"
	}
	pack := func(s string) string { return visitPrefix + base64.RawURLEncoding.EncodeToString([]byte(letter+s)) }
	// Не поместилась кампания — остаётся источник, не поместился и он — остаётся
	// то, что человек пришёл с сайта.
	for _, s := range []string{t.Source + visitSplit + t.Campaign, t.Source} {
		if p := pack(strings.TrimSuffix(s, visitSplit)); len(p) <= maxStart {
			return p
		}
	}
	letter = "d"
	return pack("")
}

const visitSplit = "\x1f"

func unpack(s string) (Touch, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(raw) == 0 {
		return Touch{}, false
	}
	source, campaign, _ := strings.Cut(string(raw[1:]), visitSplit)
	t := Touch{Channel: Site, Source: clean(source), Campaign: clean(campaign)}
	switch raw[0] {
	case 'u':
		t.Kind = KindUTM
	case 'h':
		t.Kind = KindSite
	case 'd':
		t.Kind = KindDirect
	}
	return t, t.Kind != "" && (t.Kind == KindDirect) == (t.Source == "")
}

// FromRequest определяет источник по адресу открытой страницы и заголовку
// Referer. ownHost — адрес самого сайта: переход внутри него источником не
// считается.
func FromRequest(r *http.Request, ownHost string, at time.Time) Touch {
	q := r.URL.Query()
	t := Touch{Kind: KindDirect, Channel: Site, Page: clean(r.URL.Path), At: at,
		Medium: clean(q.Get("utm_medium")), Campaign: clean(q.Get("utm_campaign")), Content: clean(q.Get("utm_content"))}
	if code, ok := ParseCode(q.Get("from")); ok {
		t.Kind, t.Source = KindLink, code
		return t
	}
	if code := q.Get("ref"); referrals.ValidCode(code) {
		t.Kind, t.Source = KindReferral, code
		return t
	}
	if s := strings.ToLower(clean(q.Get("utm_source"))); s != "" {
		t.Kind, t.Source = KindUTM, s
		return t
	}
	t.Medium, t.Campaign, t.Content = "", "", ""
	if ref, err := url.Parse(r.Referer()); err == nil && (ref.Scheme == "https" || ref.Scheme == "http") {
		host := strings.TrimPrefix(strings.ToLower(ref.Hostname()), "www.")
		if host != "" && !strings.EqualFold(host, strings.TrimPrefix(ownHost, "www.")) {
			t.Kind, t.Source = KindSite, clean(host)
		}
	}
	return t
}

// clean убирает из чужого текста всё, кроме печатных знаков, и обрезает его.
func clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if r == unicode.ReplacementChar || !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, strings.TrimSpace(s))
	if r := []rune(s); len(r) > maxValue {
		s = string(r[:maxValue])
	}
	return s
}

// Known — источник назван, а не «без метки».
func (t Touch) Known() bool { return t.Kind != KindDirect }

// Encode складывает приход в значение cookie, Decode читает его обратно. Значение
// ничего не доказывает: подменить его — то же, что открыть другую ссылку.
func (t Touch) Encode() string {
	v := url.Values{}
	for k, s := range map[string]string{
		"k": string(t.Kind), "s": t.Source, "m": t.Medium, "c": t.Campaign, "n": t.Content, "p": t.Page,
	} {
		if s != "" {
			v.Set(k, s)
		}
	}
	v.Set("t", strconv.FormatInt(t.At.Unix(), 10))
	return base64.RawURLEncoding.EncodeToString([]byte(v.Encode()))
}

// Decode проверяет каждое поле заново: cookie хранится у посетителя.
func Decode(s string, now time.Time) (Touch, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Touch{}, false
	}
	v, err := url.ParseQuery(string(raw))
	if err != nil {
		return Touch{}, false
	}
	unix, err := strconv.ParseInt(v.Get("t"), 10, 64)
	at := time.Unix(unix, 0).UTC()
	if err != nil || at.After(now.Add(time.Hour)) || now.Sub(at) > 400*24*time.Hour {
		return Touch{}, false
	}
	t := Touch{Kind: Kind(v.Get("k")), Source: clean(v.Get("s")), Medium: clean(v.Get("m")),
		Campaign: clean(v.Get("c")), Content: clean(v.Get("n")), Page: clean(v.Get("p")), Channel: Site, At: at}
	switch t.Kind {
	case KindLink:
		code, ok := ParseCode(t.Source)
		if !ok {
			return Touch{}, false
		}
		t.Source = code
	case KindReferral:
		if !referrals.ValidCode(t.Source) {
			return Touch{}, false
		}
	case KindUTM, KindSite:
		if t.Source == "" {
			return Touch{}, false
		}
	case KindDirect:
		t.Source = ""
	default:
		return Touch{}, false
	}
	return t, true
}

// Execer — пул или транзакция.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Record запоминает приход аккаунта. Самый первый записывается всегда, дальше —
// только переходы, источник которых назван.
func Record(ctx context.Context, db Execer, accountID int64, t Touch) error {
	_, err := db.Exec(ctx, `
		INSERT INTO account_sources (account_id, kind, source, medium, campaign, content, channel, page, is_first, first_at, last_at)
		SELECT $1::bigint, $2::text, $3::text, $4::text, $5::text, $6::text, $7::text, $8::text, NOT known.first,
		       $9::timestamptz, $9::timestamptz
		FROM (
			SELECT COALESCE(bool_or(is_first), false) AS first, count(*) AS total
			FROM account_sources WHERE account_id = $1::bigint
		) known
		WHERE NOT known.first OR ($10::boolean AND known.total < $11::int)
		ON CONFLICT (account_id, kind, source, campaign) DO UPDATE
		SET last_at = GREATEST(account_sources.last_at, EXCLUDED.last_at), touches = account_sources.touches + 1
	`, accountID, string(t.Kind), t.Source, t.Medium, t.Campaign, t.Content, string(t.Channel), t.Page, t.At.UTC(),
		t.Known(), maxPerAccount)
	if err != nil {
		return fmt.Errorf("record traffic source: %w", err)
	}
	return nil
}

// Visit — ключ счётчика посещений сайта.
type Visit struct {
	Kind             Kind
	Source, Campaign string
}

// maxVisitKeys — сколько разных источников считается за день по отдельности.
// Адрес страницы может написать кто угодно, и без предела таблица росла бы с
// каждой выдуманной меткой.
const maxVisitKeys = 1000

// AddVisits прибавляет посещения за день. Источники сверх предела складываются в
// одну строку kind = 'other'.
func AddVisits(ctx context.Context, db Execer, day time.Time, visits map[Visit]int) error {
	const add = `
		INSERT INTO source_visits (day, kind, source, campaign, visits)
		SELECT $1::date, $2::text, $3::text, $4::text, $5::int
		WHERE $2::text = 'other'
		   OR EXISTS (SELECT 1 FROM source_visits WHERE day = $1::date AND kind = $2 AND source = $3 AND campaign = $4)
		   OR (SELECT count(*) FROM source_visits WHERE day = $1::date) < $6::int
		ON CONFLICT (day, kind, source, campaign) DO UPDATE SET visits = source_visits.visits + EXCLUDED.visits`
	rest := 0
	for v, n := range visits {
		tag, err := db.Exec(ctx, add, day.UTC(), string(v.Kind), v.Source, v.Campaign, n, maxVisitKeys)
		if err != nil {
			return fmt.Errorf("count visits: %w", err)
		}
		if tag.RowsAffected() == 0 {
			rest += n
		}
	}
	if rest > 0 {
		if _, err := db.Exec(ctx, add, day.UTC(), "other", "", "", rest, maxVisitKeys); err != nil {
			return fmt.Errorf("count visits: %w", err)
		}
	}
	return nil
}
