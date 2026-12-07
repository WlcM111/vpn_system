package billing

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"vpn-platform/internal/billing/platega"
)

// В боевом запуске адрес API приходит из docker-compose.dev.yml: значение по
// умолчанию там перекрывает platega.DefaultBaseURL. Оба значения обязаны
// совпадать, иначе исправление адреса в коде до сервиса не доедет.
func TestComposePlategaAPIBaseDefaultMatchesClient(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "docker-compose.dev.yml"))
	if err != nil {
		t.Fatalf("docker-compose.dev.yml не читается: %v", err)
	}
	re := regexp.MustCompile(`(?m)^\s*PLATEGA_API_BASE:\s*\$\{PLATEGA_API_BASE:-([^}]*)\}\s*$`)
	m := re.FindAllSubmatch(raw, -1)
	if len(m) != 1 {
		t.Fatalf("в docker-compose.dev.yml ожидалась ровно одна строка PLATEGA_API_BASE со значением по умолчанию, найдено %d", len(m))
	}
	if got := string(m[0][1]); got != platega.DefaultBaseURL {
		t.Fatalf("PLATEGA_API_BASE по умолчанию в compose = %q, в клиенте = %q", got, platega.DefaultBaseURL)
	}
}
