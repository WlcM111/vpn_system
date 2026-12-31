package devices

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ============================================================================
// Как узнаётся устройство.
//
// Приложения Happ, INCY, v2RayTun и v2RAGE при каждом обновлении подписки
// передают постоянный номер установки в заголовке X-HWID и рядом — систему и
// модель. Источники и версии — docs/devices.md. Других признаков нет: по адресу,
// User-Agent или модели два одинаковых телефона не различить, поэтому без номера
// устройство не распознаётся вовсе, а не «угадывается».
//
// Номер свой у каждого приложения: телефон с двумя приложениями — два места.
// В базе хранится только SHA-256 номера.
// ============================================================================

// Identity — что приложение сообщило о себе.
type Identity struct {
	// Hash — SHA-256 номера; пусто — номера нет или он непригоден.
	Hash       string
	App        string
	AppVersion string
	OS         string
	OSVersion  string
	Model      string
}

// Known — устройство распознано.
func (i Identity) Known() bool { return i.Hash != "" }

var hwidRe = regexp.MustCompile(`^[a-z0-9._:=+/{}-]{8,128}$`)

// sharedIDs — номера, которые достаются разным устройствам. 9774d56d682e549c
// выдавали старые Android вместо настоящего ANDROID_ID.
var sharedIDs = map[string]bool{
	"9774d56d682e549c":                     true,
	"undefined":                            true,
	"00000000-0000-0000-0000-000000000000": true,
	"ffffffff-ffff-ffff-ffff-ffffffffffff": true,
}

// hashHWID приводит номер к отпечатку; ok=false — номер непригоден.
func hashHWID(raw string) (hash string, ok bool) {
	id := strings.ToLower(strings.TrimSpace(raw))
	if !hwidRe.MatchString(id) || sharedIDs[id] || strings.Trim(id, id[:1]) == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:]), true
}

// IdentityFromRequest читает заголовки обновления подписки.
func IdentityFromRequest(h http.Header) Identity {
	hash, _ := hashHWID(h.Get("X-Hwid"))
	id := Identity{
		Hash:       hash,
		AppVersion: clean(h.Get("X-App-Version"), 24),
		OS:         osName(clean(h.Get("X-Device-Os"), 24)),
		OSVersion:  clean(h.Get("X-Ver-Os"), 24),
		Model:      clean(h.Get("X-Device-Model"), 48),
	}
	var version string
	id.App, version = appFromUserAgent(h.Get("User-Agent"))
	if id.AppVersion == "" {
		id.AppVersion = version
	}
	return id
}

// knownApps — имена приложений так, как их пишут разработчики.
var knownApps = []struct{ mark, name string }{
	{"happ", "Happ"}, {"incy", "INCY"}, {"v2raytun", "v2RayTun"}, {"v2rage", "v2RAGE"},
	{"streisand", "Streisand"}, {"shadowrocket", "Shadowrocket"}, {"hiddify", "Hiddify"},
	{"karing", "Karing"}, {"throne", "Throne"}, {"v2rayng", "v2rayNG"}, {"v2rayn", "v2rayN"},
	{"v2box", "V2Box"}, {"nekobox", "NekoBox"}, {"foxray", "FoXray"},
}

// versionRe — «3.12.4» и подобное.
var versionRe = regexp.MustCompile(`^v?\d+(\.\d+){1,3}$`)

func appFromUserAgent(ua string) (name, version string) {
	parts := strings.FieldsFunc(clean(ua, 160), func(r rune) bool { return r == '/' || r == ' ' })
	if len(parts) == 0 {
		return "", ""
	}
	if len(parts) > 1 && versionRe.MatchString(parts[1]) {
		version = strings.TrimPrefix(parts[1], "v")
	}
	lower := strings.ToLower(parts[0])
	for _, a := range knownApps {
		if strings.HasPrefix(lower, a.mark) {
			return a.name, version
		}
	}
	return clean(parts[0], 32), version
}

func osName(s string) string {
	switch strings.ToLower(s) {
	case "ios":
		return "iOS"
	case "ipados":
		return "iPadOS"
	case "android":
		return "Android"
	case "windows", "win32", "win64":
		return "Windows"
	case "macos", "mac", "darwin", "osx":
		return "macOS"
	case "linux":
		return "Linux"
	}
	return s
}

// clean оставляет от строки приложения печатный текст ограниченной длины: её
// видят люди в боте и на сайте. Знаки разметки Telegram и HTML убираются.
func clean(s string, limit int) string {
	if !utf8.ValidString(s) {
		return ""
	}
	s = strings.Map(func(r rune) rune {
		switch {
		case !unicode.IsPrint(r), strings.ContainsRune("<>&`*_[]\\", r):
			return ' '
		default:
			return r
		}
	}, s)
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > limit {
		s = strings.TrimSpace(string(r[:limit]))
	}
	return s
}
