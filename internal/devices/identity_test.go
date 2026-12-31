package devices

import (
	"net/http"
	"strings"
	"testing"
)

func request(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

// Заголовки сняты с самих приложений и их документации (docs/devices.md).
func TestIdentityFromRealApps(t *testing.T) {
	for _, c := range []struct {
		name string
		h    http.Header
		want Identity
	}{
		{"Happ Android", request("User-Agent", "Happ/3.18.3/Android/1719403921", "X-HWID", "6a5b3f0d2c4e1a79",
			"X-Device-OS", "Android", "X-Ver-OS", "15", "X-Device-model", "SM-S921B"),
			Identity{App: "Happ", AppVersion: "3.18.3", OS: "Android", OSVersion: "15", Model: "SM-S921B"}},
		{"INCY iOS", request("User-Agent", "INCY/2.4.1/iOS", "x-hwid", "7C9E6679-7425-40DE-944B-E07FC1F90AE7",
			"x-device-os", "iOS", "x-ver-os", "18.2", "x-device-model", "iPhone16,1"),
			Identity{App: "INCY", AppVersion: "2.4.1", OS: "iOS", OSVersion: "18.2", Model: "iPhone16,1"}},
		{"v2RayTun Windows", request("User-Agent", "v2raytun/windows", "X-HWID", "4c4c4544-0051-3910-8052-b4c04f4e3132",
			"X-Device-OS", "windows", "X-Ver-OS", "10.0.26100", "X-App-Version", "2.3.7"),
			Identity{App: "v2RayTun", AppVersion: "2.3.7", OS: "Windows", OSVersion: "10.0.26100"}},
		{"v2RAGE", request("User-Agent", "v2RAGE/1.9.0", "x-hwid", strings.Repeat("0a1b2c3d", 8),
			"x-device-os", "iPadOS", "x-ver-os", "26.1", "x-device-model", "iPad14,3", "x-app-version", "1.9.0"),
			Identity{App: "v2RAGE", AppVersion: "1.9.0", OS: "iPadOS", OSVersion: "26.1", Model: "iPad14,3"}},
	} {
		got := IdentityFromRequest(c.h)
		if !got.Known() || len(got.Hash) != 64 {
			t.Errorf("%s: not recognised: %+v", c.name, got)
		}
		got.Hash = ""
		if got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestHWID(t *testing.T) {
	a, ok := hashHWID(" 7C9E6679-7425-40DE-944B-E07FC1F90AE7 ")
	b, ok2 := hashHWID("7c9e6679-7425-40de-944b-e07fc1f90ae7")
	if !ok || !ok2 || a != b {
		t.Error("letter case and spaces must not split one device in two")
	}
	for _, bad := range []string{
		"", "short", "00000000-0000-0000-0000-000000000000", "0000000000000000", "aaaaaaaaaaaa",
		"9774d56d682e549c", "9774D56D682E549C", "undefined", "номер-устройства", "with space inside",
		"line\nbreak-line", strings.Repeat("a1", 65), "'; DROP TABLE x; --",
	} {
		if hash, ok := hashHWID(bad); ok || hash != "" {
			t.Errorf("%q must not identify a device", bad)
		}
	}
}

// Строки приложения попадают в сообщения Telegram и на сайт.
func TestCleanRemovesMarkup(t *testing.T) {
	id := IdentityFromRequest(request("X-HWID", "6a5b3f0d2c4e1a79", "User-Agent", "Evil<b>/1",
		"X-Device-Model", "<script>alert(1)</script> *x* [a](tg://b) \x00\u202e"+strings.Repeat("я", 100)))
	for _, s := range []string{id.App, id.Model} {
		if strings.ContainsAny(s, "<>&`*_[]\\\x00") || strings.ContainsRune(s, '\u202e') || len([]rune(s)) > 48 {
			t.Errorf("unsafe text kept: %q", s)
		}
	}
	if got := IdentityFromRequest(request("X-HWID", "6a5b3f0d2c4e1a79", "X-Device-Model", "\xff\xfe")); got.Model != "" {
		t.Errorf("invalid UTF-8 kept: %q", got.Model)
	}
}

func TestNameIsTheOneOwnersKnow(t *testing.T) {
	for model, want := range map[string]string{
		"iPhone16,1": "iPhone 15 Pro", "iPhone14,6": "iPhone SE 3", "iPad8,11": "iPad Pro",
		"iPhone99,1": "iPhone99,1", "SM-S921B": "SM-S921B", "": "iOS",
	} {
		if got := (&Device{Kind: kindApp, OS: "iOS", Model: model}).Name(); got != want {
			t.Errorf("%q: %q, нужно %q", model, got, want)
		}
	}
	d := Device{Kind: kindApp, OS: "iOS", OSVersion: "18.2", Model: "iPhone16,1", App: "v2RAGE", AppVersion: "1.4"}
	if got := d.Describe(); got != "iPhone 15 Pro (iOS 18.2 · v2RAGE 1.4)" {
		t.Errorf("описание: %q", got)
	}
}
