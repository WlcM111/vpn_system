//go:build integration

// Package testdb поднимает PostgreSQL для интеграционных тестов и накатывает на
// него все миграции проекта в том же порядке, что контейнер migrate.
package testdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Services — порядок каталогов миграций в deploy/docker-compose.dev.yml.
var Services = []string{"platform", "billing-service", "tg-bot-gateway", "user-subscription-service",
	"vpn-orchestrator-service", "crypto-billing-service", "web-gateway"}

var (
	once    sync.Once
	baseDSN string
	baseErr error
	counter atomic.Int32
)

// start поднимает один контейнер на тестовый бинарник; удаляет его Ryuk.
func start() {
	ctx := context.Background()
	c, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("base"), postgres.WithUsername("vpn"), postgres.WithPassword("vpn"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(90*time.Second)))
	if err != nil {
		baseErr = err
		return
	}
	baseDSN, baseErr = c.ConnectionString(ctx, "sslmode=disable")
}

// New создаёт отдельную базу со всеми миграциями.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := Empty(t)
	for _, s := range Services {
		Apply(t, pool, s, "")
	}
	return pool
}

// Empty создаёт отдельную пустую базу.
func Empty(t testing.TB) *pgxpool.Pool {
	t.Helper()
	once.Do(start)
	if baseErr != nil {
		t.Fatalf("postgres: %v", baseErr)
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, baseDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("t%d_%d", os.Getpid(), counter.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, strings.Replace(baseDSN, "/base?", "/"+name+"?", 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Apply накатывает миграции сервиса. before — имя файла, перед которым
// остановиться (пусто — все).
func Apply(t testing.TB, pool *pgxpool.Pool, service, before string) {
	t.Helper()
	_, self, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(self), "..", "..", "..", "migrations", service)
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	for _, f := range files {
		if before != "" && filepath.Base(f) >= before {
			return
		}
		File(t, pool, f)
	}
}

// File выполняет один файл миграции.
func File(t testing.TB, pool *pgxpool.Pool, path string) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), string(body)); err != nil {
		t.Fatalf("%s: %v", filepath.Base(path), err)
	}
}
