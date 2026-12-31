package web_gateway

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"testing"

	"vpn-platform/internal/devices"
)

var updateCatalog = flag.Bool("update", false, "rewrite web/src/catalog.json")

const catalogFile = "../../web/src/catalog.json"

// Публичные страницы сайта собираются заранее, и каталог приложений нужен уже
// при сборке. Файл повторяет internal/clients и internal/legal; после их
// изменения: go test ./internal/web_gateway -run TestCatalogFile -update
func TestCatalogFile(t *testing.T) {
	for _, k := range []string{"APP_LINK_HAPP", "APP_LINK_INCY", "APP_LINK_V2RAYTUN",
		"PLAN_MONTHLY_PRICE_RUB", "PLAN_QUARTERLY_PRICE_RUB", "PLAN_SEMIANNUAL_PRICE_RUB", "PLAN_ANNUAL_PRICE_RUB", "DEVICE_LIMIT_ENABLED"} {
		t.Setenv(k, "")
	}
	raw, err := json.Marshal(newPageConfig(Config{BotUsername: "bot", SupportEmail: "email", SupportTelegram: "telegram", UsersPerMonth: 1, PlacePricing: devices.DefaultPricing}))
	if err != nil {
		t.Fatal(err)
	}
	var want bytes.Buffer
	if err := json.Indent(&want, raw, "", "  "); err != nil {
		t.Fatal(err)
	}
	want.WriteByte('\n')
	if *updateCatalog {
		if err := os.WriteFile(catalogFile, want.Bytes(), 0o644); err != nil { //nolint:gosec // исходный файл проекта
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(catalogFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want.Bytes()) {
		t.Fatal("web/src/catalog.json is out of date: go test ./internal/web_gateway -run TestCatalogFile -update")
	}
}

func TestFriendRule(t *testing.T) {
	for n, want := range map[int]string{
		1: "Друг оформил", 2: "2 друга оформили", 5: "5 друзей оформили", 11: "11 друзей оформили", 12: "12 друзей оформили", 21: "21 друг оформил", 22: "22 друга оформили",
	} {
		if got := friendRule(n); len(got) < len(want) || got[:len(want)] != want {
			t.Errorf("%d: %s", n, got)
		}
	}
}
