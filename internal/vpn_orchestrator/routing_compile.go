package vpn_orchestrator

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
)

// ============================================================================
// Компиляция манифеста в клиентские форматы + определение клиента.
//
// Две форматные группы (см. дизайн-документ):
//   clientGroupHapp — Happ, Incy      → Happ-профиль (DirectSites/DirectIp/...)
//   clientGroupXray — v2RayTun, Streisand → Xray-JSON (rules[] с outboundTag)
//
// Xray-JSON доставляется заголовком `routing` (base64). Профиль Happ/Incy —
// deeplink'ом в теле подписки (.../onadd/): он даёт АВТО-АКТИВАЦИЮ профиля,
// то есть пользователю не нужно ничего включать руками. В заголовок профиль
// Happ/Incy не дублируется — см. routingHeaderPayload. Профиль Happ/Incy
// выключается полем манифеста happ_profile: любой профиль заставляет эти
// клиенты скачивать геофайлы.
// ============================================================================

type clientGroup string

const (
	clientGroupHapp clientGroup = "happ"
	clientGroupXray clientGroup = "xray"
)

type clientFamily string

const (
	clientFamilyUnknown   clientFamily = ""
	clientFamilyHapp      clientFamily = "happ"
	clientFamilyIncy      clientFamily = "incy"
	clientFamilyStreisand clientFamily = "streisand"
	clientFamilyV2RayTun  clientFamily = "v2raytun"
	clientFamilyV2Rage    clientFamily = "v2rage"
)

// Стандартные гео-базы (те же, что в профиле по умолчанию Happ).
// Нужны, потому что активация профиля гейтится успешной загрузкой гео-файлов.
const (
	happGeoIPURL   = "https://github.com/Loyalsoldier/v2ray-rules-dat/releases/latest/download/geoip.dat"
	happGeoSiteURL = "https://github.com/Loyalsoldier/v2ray-rules-dat/releases/latest/download/geosite.dat"
)

// routingGeoEpoch — фиксированная точка отсчёта метки LastUpdated
// (2027-01-01T00:00:00Z). Значение константно и меняться не должно: от него
// откладывается version манифеста.
//
// Точка вынесена в будущее намеренно. Прежняя схема брала метку из mtime файла
// манифеста, то есть отдавала «сейчас». Если новая метка окажется РАНЬШЕ уже
// сохранённой у клиента, Happ не станет перекачивать геофайлы — а профиль
// теперь ссылается на geosite:category-ru, которого в старом кэше может не
// быть, и правила молча перестанут совпадать. Эпоха в будущем гарантирует, что
// первая же выдача после перехода строго позже любого mtime-значения.
const routingGeoEpoch int64 = 1798761600

// routingGeoVersionStep — шаг между версиями манифеста, секунды (сутки).
const routingGeoVersionStep int64 = 86400

// manifestVersionStamp возвращает метку LastUpdated для профиля Happ.
//
// Раньше бралось время изменения файла-манифеста. Это давало ложные
// срабатывания: mtime меняется при каждом передеплое и при любом touch, даже
// когда правила остались прежними. По документации Happ метка позже
// сохранённой форсирует загрузку геофайлов, а активация профиля гейтится её
// успешным завершением (таймаут 3 минуты, потом ошибка). То есть каждый
// передеплой отправлял всех пользователей качать геобазы заново, и всё это
// время сплит-роутинг у них не был применён — трафик шёл мимо правил. Ровно
// так и выглядела жалоба «иногда нужно заново загрузить геофайлы и
// переподключиться».
//
// Теперь метка детерминированно выводится из поля version манифеста: она
// переживает рестарт, передеплой и пересоздание контейнера, а растёт ТОЛЬКО
// когда версию подняли осознанно. Правка списков доменов версии не требует —
// инлайн-правила едут в самом профиле и применяются без загрузки файлов.
// Версию поднимают тогда, когда клиентам действительно надо перекачать
// геобазы (сменились ссылки или обновилось содержимое зеркала).
//
// Фолбэк на mtime сохранён для манифестов без поля version.
func manifestVersionStamp(m *RoutingManifest) int64 {
	if m != nil && m.Version > 0 {
		return routingGeoEpoch + int64(m.Version)*routingGeoVersionStep
	}
	path := routingManifestPath()
	if path == "" {
		return routingGeoEpoch
	}
	st, err := os.Stat(path)
	if err != nil {
		return routingGeoEpoch
	}
	return st.ModTime().Unix()
}

// detectClientGroup определяет формат роутинга для запроса.
// Приоритет: явный параметр ?c= (его проставляет бот по выбору пользователя),
// затем X-Client, User-Agent, затем безопасный дефолт.
func detectClientGroup(r *http.Request) clientGroup {
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("c"))) {
	case "happ", "incy":
		return clientGroupHapp
	case "xray", "v2raytun", "streisand", "v2rage":
		return clientGroupXray
	}

	if strings.Contains(strings.ToLower(strings.TrimSpace(r.Header.Get("X-Client"))), "incy") {
		return clientGroupHapp
	}

	ua := strings.ToLower(r.UserAgent())
	switch {
	case strings.Contains(ua, "happ"), strings.Contains(ua, "incy"):
		return clientGroupHapp
	case strings.Contains(ua, "v2raytun"), strings.Contains(ua, "streisand"),
		strings.Contains(ua, "v2ray"), strings.Contains(ua, "xray"):
		return clientGroupXray
	}

	// Неизвестный клиент: Xray-JSON — более распространённый формат.
	return clientGroupXray
}

// detectClientFamily определяет точное семейство VPN-клиента.
// Когда бот передаёт групповую подсказку (?c=happ или ?c=xray), семейство
// дополнительно уточняется по заголовкам X-Client и User-Agent, чтобы Happ и
// Incy (или v2RayTun и Streisand) получили свой нативный формат параметров.
func detectClientFamily(r *http.Request) clientFamily {
	c := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("c")))
	xClient := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Client")))
	ua := strings.ToLower(r.UserAgent())

	switch c {
	case "incy":
		return clientFamilyIncy
	case "v2raytun":
		return clientFamilyV2RayTun
	case "streisand":
		return clientFamilyStreisand
	case "v2rage":
		return clientFamilyV2Rage
	case "happ":
		if strings.Contains(xClient, "incy") || strings.Contains(ua, "incy") {
			return clientFamilyIncy
		}
		return clientFamilyHapp
	case "xray":
		if strings.Contains(ua, "streisand") {
			return clientFamilyStreisand
		}
		return clientFamilyV2RayTun
	}

	if strings.Contains(xClient, "incy") {
		return clientFamilyIncy
	}
	switch {
	case strings.Contains(ua, "incy"):
		return clientFamilyIncy
	case strings.Contains(ua, "happ"):
		return clientFamilyHapp
	case strings.Contains(ua, "streisand"):
		return clientFamilyStreisand
	case strings.Contains(ua, "v2rage"):
		return clientFamilyV2Rage
	case strings.Contains(ua, "v2raytun"), strings.Contains(ua, "v2ray"), strings.Contains(ua, "xray"):
		return clientFamilyV2RayTun
	default:
		return clientFamilyUnknown
	}
}

// ---------------------------------------------------------------------------
// Xray-JSON (v2RayTun, Streisand)
// ---------------------------------------------------------------------------

type xrayRoutingRule struct {
	Type        string   `json:"type"`
	OutboundTag string   `json:"outboundTag"`
	Name        string   `json:"__name__,omitempty"`
	Domain      []string `json:"domain,omitempty"`
	IP          []string `json:"ip,omitempty"`
}

type xrayRouting struct {
	DomainStrategy string            `json:"domainStrategy"`
	DomainMatcher  string            `json:"domainMatcher"`
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Balancers      []any             `json:"balancers"`
	Rules          []xrayRoutingRule `json:"rules"`
}

// compileXrayRoutingB64 собирает Xray-совместимый объект роутинга.
// Порядок правил важен: block → proxy → direct (более специфичное раньше).
func compileXrayRoutingB64(m *RoutingManifest) string {
	if m == nil {
		return ""
	}

	rules := make([]xrayRoutingRule, 0, 6)

	directDomains := append([]string{}, m.DirectDomains...)
	directIPs := append([]string{}, m.DirectIPs...)
	if m.GeoRules.Enabled {
		directDomains = append(directDomains, m.GeoRules.DirectSites...)
		directIPs = append(directIPs, m.GeoRules.DirectIPs...)
	}

	rules = appendXrayRules(rules, "block", "Block", m.BlockDomains, nil)
	rules = appendXrayRules(rules, "proxy", "Force proxy", m.ProxyDomains, m.ProxyIPs)
	rules = appendXrayRules(rules, "direct", "Direct", directDomains, directIPs)
	if len(rules) == 0 {
		return ""
	}

	name := strings.TrimSpace(m.Name)
	if name == "" {
		name = "House VPN"
	}

	payload := xrayRouting{
		// AsIs — без предварительного резолва. Наш список direct содержит только
		// .ru/.рф, поэтому при IPIfNonMatch Xray резолвил КАЖДЫЙ иностранный домен
		// через российский DNS, и заблокированные сайты не открывались.
		DomainStrategy: "AsIs",
		DomainMatcher:  "hybrid",
		ID:             stableRoutingID(name),
		Name:           name,
		Balancers:      []any{},
		Rules:          rules,
	}

	buf, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(buf)
}

// appendXrayRules добавляет к правилам Xray отдельное правило для доменов и
// отдельное — для IP.
//
// В Xray все условия одного правила должны выполниться ОДНОВРЕМЕННО. Правило
// с domain и ip сразу совпадает только с соединением, у которого подходят и
// имя, и адрес. При domainStrategy AsIs адрес у доменного запроса неизвестен,
// поэтому такое правило не срабатывает никогда: прежнее «Direct Russia» со
// списком доменов и частными сетями в одном объекте не отправляло напрямую
// ни один домен — весь трафик v2RayTun и Streisand шёл через VPN.
func appendXrayRules(rules []xrayRoutingRule, tag, name string, domains, ips []string) []xrayRoutingRule {
	if len(domains) > 0 {
		rules = append(rules, xrayRoutingRule{
			Type: "field", OutboundTag: tag, Name: name, Domain: domains,
		})
	}
	if len(ips) > 0 {
		rules = append(rules, xrayRoutingRule{
			Type: "field", OutboundTag: tag, Name: name + " IP", IP: ips,
		})
	}
	return rules
}

// ---------------------------------------------------------------------------
// Happ-профиль (Happ, Incy)
// ---------------------------------------------------------------------------

type happRouting struct {
	Name        string `json:"Name"`
	GlobalProxy string `json:"GlobalProxy"`

	// UseChunkFiles — Happ вырезает из геофайлов только нужные секции.
	// Обязательно для iOS: там лимит памяти ядра 50 МБ, без нарезки Xray падает.
	UseChunkFiles string `json:"UseChunkFiles"`

	RemoteDNSType     string `json:"RemoteDNSType,omitempty"`
	RemoteDNSDomain   string `json:"RemoteDNSDomain,omitempty"`
	RemoteDNSIP       string `json:"RemoteDNSIP,omitempty"`
	DomesticDNSType   string `json:"DomesticDNSType,omitempty"`
	DomesticDNSDomain string `json:"DomesticDNSDomain,omitempty"`
	DomesticDNSIP     string `json:"DomesticDNSIP,omitempty"`

	Geoipurl   string `json:"Geoipurl"`
	Geositeurl string `json:"Geositeurl"`

	// LastUpdated — метка времени. По документации Happ именно она запускает
	// принудительную загрузку геофайлов, а активация профиля гейтится успешной
	// загрузкой. Без этого поля тумблер маршрутизации не включается сам.
	LastUpdated string `json:"LastUpdated"`

	// RouteOrder — порядок проверки правил. Без него порядок не определён.
	RouteOrder string `json:"RouteOrder"`

	DirectSites []string `json:"DirectSites"`
	DirectIp    []string `json:"DirectIp"`
	ProxySites  []string `json:"ProxySites"`
	ProxyIp     []string `json:"ProxyIp"`
	BlockSites  []string `json:"BlockSites"`
	BlockIp     []string `json:"BlockIp"`

	DomainStrategy string `json:"DomainStrategy"`
	FakeDNS        string `json:"FakeDNS"`
}

// happValues готовит список значений для Happ-профиля: обрезает пробелы и
// пропускает пустые строки. Сами значения не меняются.
//
// Happ передаёт значения в Xray-ядро как есть — это видно по официальному
// примеру из документации, где в DirectSites стоит "geosite:ru" с префиксом.
// Поэтому префиксы Xray срезать НЕЛЬЗЯ, и "domain:" — не исключение.
//
// В Xray (infra/conf/router.go, parseDomainRule) запись без префикса — это
// Domain_Plain, поиск ПОДСТРОКИ, как у "keyword:". А "domain:" — это
// Domain_Domain: сам домен и его поддомены. Раньше префикс срезался, и
// правило "domain:hh.ru" превращалось в "hh.ru", которое совпадает и с
// ahh.ru, и с hh.ru.example.com. Для списка исключений «напрямую» это
// недопустимо: чужие сайты уходили бы мимо VPN.
func happValues(in []string) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		out = append(out, v)
	}
	return out
}

// compileHappRoutingB64 собирает профиль в формате Happ/Incy.
// Name держим стабильным: клиенты обновляют профиль с тем же именем,
// а не плодят дубликаты при каждом обновлении подписки.
//
// Пустая строка — профиль не отдаётся: манифеста нет, правил нет или
// профиль выключен полем happ_profile (тогда Happ/Incy не качают геофайлы).
func compileHappRoutingB64(m *RoutingManifest) string {
	if !m.happProfileEnabled() {
		return ""
	}

	directSites := happValues(m.DirectDomains)
	directIPs := happValues(m.DirectIPs)
	if m.GeoRules.Enabled {
		directSites = append(directSites, m.GeoRules.DirectSites...)
		directIPs = append(directIPs, m.GeoRules.DirectIPs...)
	}
	if len(directSites) == 0 && len(directIPs) == 0 &&
		len(m.ProxyDomains) == 0 && len(m.BlockDomains) == 0 {
		return ""
	}

	name := strings.TrimSpace(m.Name)
	if name == "" {
		name = "House VPN"
	}
	// Ограничение клиента на длину имени профиля.
	//
	// Режем по рунам, а не по байтам: len() для строки в Go возвращает байты,
	// и граница могла попасть в середину многобайтового символа. Кириллическое
	// имя приезжало в клиент с повреждённым символом на конце, а сам лимит
	// срабатывал вдвое раньше (25 байт — это ~12 русских букв).
	if r := []rune(name); len(r) > 25 {
		name = string(r[:25])
	}

	payload := happRouting{
		Name:          name,
		GlobalProxy:   "true",
		UseChunkFiles: "true",
		// Гео-файлы обязательны: активация профиля в Happ гейтится их успешной
		// загрузкой. Ссылки — стандартные loyalsoldier, как в профиле по умолчанию.
		Geoipurl:   happGeoIPURL,
		Geositeurl: happGeoSiteURL,
		// Метка времени = версия манифеста. Меняется при каждой правке файла,
		// поэтому клиент перекачает гео-файлы и переприменит профиль.
		LastUpdated:    strconv.FormatInt(manifestVersionStamp(m), 10),
		RouteOrder:     "block-proxy-direct",
		DirectSites:    directSites,
		DirectIp:       directIPs,
		ProxySites:     happValues(m.ProxyDomains),
		ProxyIp:        happValues(m.ProxyIPs),
		BlockSites:     happValues(m.BlockDomains),
		BlockIp:        []string{},
		DomainStrategy: "AsIs",
		FakeDNS:        "false",
	}

	if m.DNS.RemoteIP != "" {
		payload.RemoteDNSIP = m.DNS.RemoteIP
		payload.RemoteDNSType = "DoH"
		payload.RemoteDNSDomain = m.DNS.RemoteDoH
	}
	if m.DNS.DomesticIP != "" {
		payload.DomesticDNSIP = m.DNS.DomesticIP
		payload.DomesticDNSType = "DoH"
		payload.DomesticDNSDomain = m.DNS.DomesticDoH
	}
	// Если в манифесте заданы свои гео-ссылки — используем их.
	//
	// Условие geo_rules.enabled здесь снято намеренно. Ссылки и правила — не
	// одно и то же: enabled включает правила geosite:/geoip:, а ссылки нужны
	// всегда, потому что активация профиля в Happ гейтится успешной загрузкой
	// файлов (см. комментарий к LastUpdated). С дефолтными ссылками на GitHub
	// загрузка ~30 МБ из России растягивается на минуты, и всё это время
	// сплит-роутинг у пользователя не применён: трафик идёт мимо правил.
	// Своё зеркало на ноде отдаёт те же файлы за секунды.
	if m.GeoRules.GeoIPURL != "" {
		payload.Geoipurl = m.GeoRules.GeoIPURL
	}
	if m.GeoRules.GeoSiteURL != "" {
		payload.Geositeurl = m.GeoRules.GeoSiteURL
	}

	buf, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(buf)
}

// ---------------------------------------------------------------------------
// Вспомогательное
// ---------------------------------------------------------------------------

// stableRoutingID — детерминированный UUID-подобный идентификатор профиля.
// Стабилен между рестартами: клиент видит «тот же профиль», а не новый.
func stableRoutingID(seed string) string {
	sum := sha1.Sum([]byte("house-vpn-routing:" + seed))
	h := hex.EncodeToString(sum[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// routingHeaderPayload возвращает значение заголовка `routing` для группы
// клиентов.
//
// Happ и Incy получают профиль в теле подписки deeplink'ом .../onadd/
// (routingBodyLines) — оба клиента документируют этот способ, и именно он
// включает авто-активацию. Дублировать тот же профиль в заголовке незачем и
// вредно: список прямых исключений занимает килобайты, а заголовки ответа
// упираются в буфер прокси перед сервисом (у nginx по умолчанию 4–8 КБ) —
// при переполнении подписка целиком отдаёт 502.
//
// v2RayTun и Streisand читают роутинг только из заголовка — им он остаётся.
func routingHeaderPayload(group clientGroup, xrayB64 string) string {
	if group == clientGroupHapp {
		return ""
	}
	return xrayB64
}

// routingBodyLines возвращает строки, которые надо добавить В ТЕЛО подписки
// для Happ/Incy. Формат `.../onadd/` включает авто-активацию профиля —
// пользователь не нажимает ничего, роутинг применяется сам.
func routingBodyLines(group clientGroup, happB64 string) []string {
	if group != clientGroupHapp || happB64 == "" {
		return nil
	}
	return []string{
		"happ://routing/onadd/" + happB64,
		"incy://routing/onadd/" + happB64,
	}
}
