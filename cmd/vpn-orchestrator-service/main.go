package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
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
	"vpn-platform/internal/vpn_orchestrator"
)

func main() {
	logger.Init()

	ctx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	commonmetrics.StartServer(ctx, ":9090")

	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		log.Fatal("DATABASE_URL is required")
	}

	pool, err := postgres.NewPool(ctx, dsn)
	if err != nil {
		log.Fatalf("failed to init postgres: %v", err)
	}
	defer pool.Close()

	// P2: персистентный счётчик ретраев консьюмера (переживает рестарты).
	commonkafka.SetAttemptStore(commonkafka.NewDBAttemptStore(pool))

	var producer *commonkafka.Producer
	var brokers []string

	brokersEnv := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if brokersEnv != "" {
		brokers = strings.Split(brokersEnv, ",")
		for i := range brokers {
			brokers[i] = strings.TrimSpace(brokers[i])
		}
		producer = commonkafka.NewProducer(brokers)
	} else {
		log.Println("[vpn-orchestrator] KAFKA_BROKERS not set, kafka disabled")
	}

	consumerWorkers := parseIntEnv("CONSUMER_WORKERS", 3)

	cdnQuota, err := vpn_orchestrator.LoadCDNQuotaPolicyFromEnv()
	if err != nil {
		log.Fatalf("invalid CDN quota configuration: %v", err)
	}
	log.Printf("[vpn-orchestrator] cdn quota: enabled=%v enforce=%v limit=%d bytes fail_mode=%s",
		cdnQuota.Enabled, cdnQuota.Enforce, cdnQuota.LimitBytes, cdnQuota.FailMode)

	trialServer := strings.TrimSpace(os.Getenv("TRIAL_SERVER"))
	if trialServer == "" {
		trialServer = strings.TrimSpace(os.Getenv("TRIAL_SERVER_KEY"))
	}
	if trialServer == "" {
		trialServer = strings.TrimSpace(os.Getenv("TRIAL_COUNTRY_CODE"))
	}
	if trialServer == "" {
		trialServer = "RO"
	}

	repo := vpn_orchestrator.NewRepository(pool)
	svc := vpn_orchestrator.NewService(repo, producer, vpn_orchestrator.ServiceConfig{
		FeedFormat:       strings.TrimSpace(os.Getenv("SUBSCRIPTION_FEED_FORMAT")),
		NodeHeartbeatTTL: parseDurationEnv("NODE_HEARTBEAT_TTL", 90*time.Second),
		DefaultMaxUsers:  parseIntEnv("NODE_DEFAULT_MAX_USERS", vpn_orchestrator.DefaultNodeMaxUsers),
		DefaultWeight:    parseIntEnv("NODE_DEFAULT_WEIGHT", 100),
		SoftOverflow:     parseBoolEnv("BALANCER_SOFT_OVERFLOW", true),
		TrialServer:      trialServer,
		CDNQuota:         cdnQuota,
		CatalogTTL:       5 * time.Second,
		KeyWait:          3 * time.Second,
	})

	// Ключи прежней версии переносятся до первого запроса и события: иначе
	// знакомые люди на минуту остались бы без ключей.
	if n, err := repo.ImportSharedKeys(ctx); err != nil {
		log.Fatalf("failed to import shared keys: %v", err)
	} else if n > 0 {
		log.Printf("[vpn-orchestrator] shared keys imported: %d", n)
	}

	httpAddr := strings.TrimSpace(os.Getenv("VPN_ORCHESTRATOR_HTTP_ADDR"))
	if httpAddr == "" {
		httpAddr = ":8084"
	}

	mux := http.NewServeMux()
	vpn_orchestrator.NewHTTPHandlers(svc).Register(mux)

	httpserver.RegisterLivez(mux)
	httpserver.RegisterReadyz(mux, func(ctx context.Context) error {
		return pool.Ping(ctx)
	})

	server := &http.Server{
		Addr:              httpAddr,
		Handler:           commonmetrics.HTTPMetricsMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	// Чего дожидаться при остановке: чтение Kafka и публикация событий.
	var work background.Group

	if len(brokers) > 0 {
		for i := 0; i < consumerWorkers; i++ {
			work.Go(func() {
				r := commonkafka.NewReader(brokers, commonkafka.TopicSubscriptionEvents, "vpn-orchestrator-service")
				if err := vpn_orchestrator.RunSubscriptionEventsConsumer(ctx, r, svc); err != nil {
					log.Printf("[vpn-orchestrator] subscription events consumer stopped: %v", err)
				}
			})
			work.Go(func() {
				r := commonkafka.NewReader(brokers, commonkafka.TopicVPNEvents, "vpn-orchestrator-service")
				if err := vpn_orchestrator.RunVPNEventsConsumer(ctx, r, svc); err != nil {
					log.Printf("[vpn-orchestrator] vpn events consumer stopped: %v", err)
				}
			})
		}
	}

	go func() {
		log.Printf("[vpn-orchestrator] http started on %s", httpAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("vpn-orchestrator http server error: %v", err)
		}
	}()

	work.Go(func() { outbox.RunPublisher(ctx, pool, producer, "vpn-orchestrator-service") })

	go svc.RunReconcileWorker(ctx, vpn_orchestrator.ReconcileConfig{
		Interval:        parseDurationEnv("RECONCILE_INTERVAL", 10*time.Minute),
		BatchSize:       parseIntEnv("RECONCILE_BATCH_SIZE", 200),
		RefreshInterval: parseDurationEnv("RECONCILE_REFRESH_INTERVAL", 24*time.Hour),
		Pace:            parseDurationEnv("RECONCILE_PACE", time.Second),
	})

	metricsCollector := vpn_orchestrator.NewMetricsCollector(
		pool,
		parseDurationEnv("METRICS_COLLECT_INTERVAL", 15*time.Second),
		parseDurationEnv("METRICS_HEAVY_INTERVAL", 60*time.Second),
		parseDurationEnv("NODE_HEARTBEAT_TTL", 90*time.Second),
		brokers,
	).WithBackupDir(strings.TrimSpace(os.Getenv("BACKUP_DIR")))
	go metricsCollector.Run(ctx)

	go svc.RunCDNQuotaWorker(
		ctx,
		parseDurationEnv("CDN_QUOTA_WORKER_INTERVAL", 5*time.Minute),
		parseIntEnv("CDN_QUOTA_RESET_BATCH_SIZE", 500),
	)

	go outbox.RunCleanup(ctx, pool)

	<-stop
	log.Println("[vpn-orchestrator] shutting down...")
	appCancel()

	// Через 10 секунд Docker завершит контейнер сам, поэтому запас — две.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	_ = server.Shutdown(shutdownCtx)
	work.Wait(shutdownCtx)
	if producer != nil {
		_ = producer.Close()
	}
}

func parseDurationEnv(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	if d, err := time.ParseDuration(v); err == nil && d > 0 {
		return d
	}
	return fallback
}

func parseIntEnv(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	if n, err := strconv.Atoi(v); err == nil && n > 0 {
		return n
	}
	return fallback
}

func parseBoolEnv(key string, fallback bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if v == "" {
		return fallback
	}
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return fallback
}
