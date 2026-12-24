package vpn_orchestrator

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewestBackup(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, size int, age time.Duration) time.Time {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-age).Truncate(time.Second)
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
		return at
	}

	if _, err := newestBackup(dir, 100); !errors.Is(err, errNoBackup) {
		t.Fatalf("пустой каталог: %v", err)
	}
	write("vpn_platform_1.sql.gz", 20, time.Minute) // оборвавшийся pg_dump
	if _, err := newestBackup(dir, 100); !errors.Is(err, errNoBackup) {
		t.Fatalf("пустой архив принят за копию: %v", err)
	}
	write("vpn_platform_2.sql.gz", 200, 48*time.Hour)
	want := write("vpn_platform_3.sql.gz", 200, 24*time.Hour)
	if err := os.Mkdir(filepath.Join(dir, "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := newestBackup(dir, 100)
	if err != nil || !got.Equal(want) {
		t.Fatalf("newestBackup = %v, %v; ожидалось %v", got, err, want)
	}
	if _, err := newestBackup(filepath.Join(dir, "нет-такого"), 100); err == nil {
		t.Fatal("отсутствующий каталог не дал ошибки")
	}
}
