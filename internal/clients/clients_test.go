package clients

import (
	"net/url"
	"strings"
	"testing"
)

const link = "https://sub.race-src.com/sub/11111111-2222-3333-4444-555555555555"

func TestImportURL(t *testing.T) {
	want := map[string]string{
		"v2rage":    "v2rage://import?url=https%3A%2F%2Fsub.race-src.com%2Fsub%2F11111111-2222-3333-4444-555555555555%3Fc%3Dv2rage",
		"incy":      "incy://add/" + link + "?c=incy",
		"happ":      "happ://add/" + link + "?c=happ",
		"v2raytun":  "v2raytun://import/" + link + "?c=v2raytun",
		"streisand": "streisand://import/" + link + "?c=streisand",
	}
	for key, w := range want {
		a, ok := Lookup(key)
		if !ok {
			t.Fatalf("no app %s", key)
		}
		for _, p := range Platforms {
			// Пакет Happ для Linux свою схему в системе не регистрирует.
			want := w
			if key == "happ" && p.ID == Linux {
				want = ""
			}
			if got := a.ImportURL(p.ID, link); got != want {
				t.Errorf("%s/%s: %s, want %s", p.ID, key, got, want)
			}
			if a.DirectImport(p.ID) != (want != "") {
				t.Errorf("%s/%s: DirectImport = %v", p.ID, key, a.DirectImport(p.ID))
			}
		}
		if len(a.Manual) == 0 {
			t.Errorf("%s: manual steps are required", key)
		}
	}
	if len(want) != len(apps) {
		t.Errorf("test covers %d apps of %d", len(want), len(apps))
	}
}

// Мёртвые ссылки не должны вернуться: 29.12.2026 этих карточек нет ни в
// российском магазине, ни в США, ни в Казахстане.
func TestCatalog(t *testing.T) {
	dead := []string{"id6783623643", "id6476628951", "id=com.happproxy", "id6799917773"}
	for _, p := range Platforms {
		offers := Offers(p.ID)
		if len(offers) == 0 || !offers[0].Recommended {
			t.Errorf("%s: first offer must be recommended", p.ID)
		}
		for i, o := range offers {
			if _, ok := Lookup(o.App); !ok {
				t.Errorf("%s: unknown app %s", p.ID, o.App)
			}
			if i > 0 && o.Recommended {
				t.Errorf("%s: more than one recommended app", p.ID)
			}
			if u, err := url.Parse(o.InstallURL); o.InstallURL != "" && (err != nil || u.Scheme != "https") {
				t.Errorf("%s/%s: bad url %s", p.ID, o.App, o.InstallURL)
			}
			// Приложение, которое негде скачать, не рекомендуют и объясняют почему.
			if o.InstallURL == "" && (o.Recommended || o.ForeignStore || o.Note == "" || o.Store != storeNone) {
				t.Errorf("%s/%s: no explanation why there is no download link", p.ID, o.App)
			}
			// Кнопка «Подключить» рекомендованного приложения открывает его сама.
			if app, _ := Lookup(o.App); o.Recommended && !app.DirectImport(p.ID) {
				t.Errorf("%s: the recommended app %s cannot be opened by a link", p.ID, o.App)
			}
			for _, d := range dead {
				if strings.Contains(o.InstallURL, d) {
					t.Errorf("%s/%s: dead link %s", p.ID, o.App, o.InstallURL)
				}
			}
			if o.ForeignStore != strings.Contains(o.Note, "В российском App Store приложения нет") {
				t.Errorf("%s/%s: availability note does not match the flag", p.ID, o.App)
			}
			if got, ok := FindOffer(p.ID, o.App); !ok || got != o {
				t.Errorf("FindOffer(%s, %s)", p.ID, o.App)
			}
		}
	}
	// Точный адрес из задания.
	if o, _ := FindOffer(IOS, "v2rage"); o.InstallURL != "https://apps.apple.com/ru/app/v2rage/id6761075402?l=en-GB" {
		t.Errorf("v2RAGE link changed: %s", o.InstallURL)
	}
	// Без номера устройства подписку не получить: такие приложения не предлагают.
	for _, p := range Platforms {
		if _, ok := FindOffer(p.ID, "streisand"); ok {
			t.Errorf("%s: Streisand does not send a device id", p.ID)
		}
	}
}

func TestSiteLinkOverride(t *testing.T) {
	t.Setenv("APP_LINK_HAPP", "https://mirror.example/happ")
	if o, _ := FindOffer(Windows, "happ"); o.InstallURL != "https://mirror.example/happ" {
		t.Errorf("override ignored: %s", o.InstallURL)
	}
	for _, bad := range []string{"javascript:alert(1)", "http://x.y", "https://x.y/a b", "https://x.y/)[x](", "  "} {
		t.Setenv("APP_LINK_HAPP", bad)
		if o, _ := FindOffer(Windows, "happ"); o.InstallURL != "https://www.happ.su/main" {
			t.Errorf("unsafe override %q accepted: %s", bad, o.InstallURL)
		}
	}
}

func TestParsePlatform(t *testing.T) {
	if p, ok := ParsePlatform("ios"); !ok || p != IOS {
		t.Error("ios")
	}
	if _, ok := ParsePlatform("tv"); ok {
		t.Error("unknown platform accepted")
	}
}
