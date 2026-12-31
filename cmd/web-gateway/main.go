package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"vpn-platform/internal/common/background"
	"vpn-platform/internal/common/httpserver"
	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/logger"
	commonmetrics "vpn-platform/internal/common/metrics"
	"vpn-platform/internal/common/outbox"
	"vpn-platform/internal/common/postgres"
	"vpn-platform/internal/web_gateway"
)

func main() {
	logger.Init()
	checkConfig := flag.Bool("check-config", false, "проверить настройки и выйти: ни базы, ни Kafka не нужно")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := web_gateway.LoadConfig()
	if err != nil {
		log.Fatalf("[web] configuration: %v", err)
	}
	if *checkConfig {
		log.Printf("[web] configuration is complete for %s", cfg.PublicURL)
		return
	}
	brokers := splitList(os.Getenv("KAFKA_BROKERS"))
	if len(brokers) == 0 {
		log.Fatal("[web] KAFKA_BROKERS is required")
	}
	pool, err := postgres.NewPool(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatalf("[web] failed to connect postgres: %v", err)
	}
	defer pool.Close()
	producer := commonkafka.NewProducer(brokers)
	defer func() { _ = producer.Close() }()

	app, err := web_gateway.New(cfg, pool, outbox.NewCommands(producer, pool))
	if err != nil {
		log.Fatalf("[web] %v", err)
	}
	commonmetrics.StartServer(ctx, ":9090")
	go app.RunCleanup(ctx)
	go app.WatchPromo(ctx)
	var work background.Group
	work.Go(func() { app.CountVisits(ctx) })

	mux := http.NewServeMux()
	httpserver.RegisterLivez(mux)
	httpserver.RegisterReadyz(mux, pool.Ping)
	mux.Handle("/", app.Handler())

	addr := strings.TrimSpace(os.Getenv("WEB_HTTP_ADDR"))
	if addr == "" {
		addr = ":8080"
	}
	server := httpserver.New(addr, mux)
	go func() {
		log.Printf("[web] http server started on %s for %s", addr, cfg.PublicURL)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[web] http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[web] shutting down...")
	// Через 10 секунд Docker завершит контейнер сам, поэтому запас — две.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
	work.Wait(shutdownCtx)
}

func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
