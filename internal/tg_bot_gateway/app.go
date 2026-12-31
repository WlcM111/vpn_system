package tg_bot_gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/common/background"
	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	"vpn-platform/internal/common/postgres"
	"vpn-platform/internal/devices"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	kafkago "github.com/segmentio/kafka-go"
)

type App struct {
	bot        *tgbotapi.BotAPI
	stateStore StateStore
	backend    Backend

	kafkaProducer *commonkafka.Producer
	// notificationReader создаёт читателя tg.notifications; nil — без Kafka.
	notificationReader func() *kafkago.Reader
	// commandPublisher отправляет команды сервисам. С базой это outbox.Commands:
	// нажатие не пропадёт, если Kafka не отвечает. nil — через kafkaProducer.
	commandPublisher jsonPublisher
	gates            *chatGates
	stopOnce         sync.Once
	webhook          *http.Server // nil — режим опроса

	ctx    context.Context
	cancel context.CancelFunc
	// work — то, чего дожидается Stop, stopReading прекращает чтение Kafka.
	work        background.Group
	reading     context.Context
	stopReading context.CancelFunc
	pgPool      *pgxpool.Pool
	accounts    *accounts.Repository // nil — без базы (mock-режим)
	site        *siteConfig          // nil — сайт не настроен
	stopCh      chan struct{}
	documents   *documentsStore

	referralUsersPerMonth int // N приглашённых на 1 месяц (для показа на экране)
	// placePricing — цена места под устройство: та же, что у billing.
	placePricing devices.Pricing
}

// jsonPublisher — отправка JSON-сообщения в топик Kafka.
type jsonPublisher interface {
	PublishJSON(ctx context.Context, topic, key string, v any) error
}

func (a *App) kafkaEnabled() bool {
	return a.kafkaProducer != nil
}

func NewApp() (*App, error) {
	token := strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN"))
	if token == "" {
		return nil, ErrMissingToken
	}

	placePricing, err := devices.LoadPricing()
	if err != nil {
		return nil, err
	}
	bot, err := tgbotapi.NewBotAPIWithClient(token, telegramAPIBase()+"/bot%s/%s", newTelegramHTTP())
	if err != nil {
		return nil, err
	}
	bot.Debug = false

	var pgPool *pgxpool.Pool
	stateStore := NewMemoryStateStore()

	if dsn := strings.TrimSpace(os.Getenv("DATABASE_URL")); dsn != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		pool, err := postgres.NewPool(ctx, dsn)
		if err != nil {
			return nil, err
		}

		pgPool = pool
		stateStore = NewPostgresStateStore(pool)
	}

	var kafkaProducer *commonkafka.Producer
	var notificationReader func() *kafkago.Reader

	brokersEnv := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if brokersEnv != "" {
		brokers := strings.Split(brokersEnv, ",")
		for i := range brokers {
			brokers[i] = strings.TrimSpace(brokers[i])
		}

		kafkaProducer = commonkafka.NewProducer(brokers)
		notificationReader = func() *kafkago.Reader {
			return commonkafka.NewReader(brokers, commonkafka.TopicTgNotifications, "tg-bot-gateway")
		}
	} else {
		log.Println("[tg-bot] KAFKA_BROKERS not set, work in pure local/mock mode")
	}

	directBaseURL := strings.TrimSpace(os.Getenv("TG_SUBSCRIPTION_DIRECT_BASE_URL"))
	if directBaseURL == "" {
		directBaseURL = strings.TrimSpace(os.Getenv("TG_SUBSCRIPTION_BASE_URL"))
	}

	backend := NewMockBackend(kafkaProducer, directBaseURL)
	isProduction := strings.EqualFold(strings.TrimSpace(os.Getenv("APP_ENV")), "production")
	allowMock := strings.EqualFold(strings.TrimSpace(os.Getenv("TG_ALLOW_MOCK_BACKEND")), "true")
	// В production mock-режим запрещён всегда: подписка не должна активироваться
	// без реальной оплаты, даже если Kafka недоступна или флаг выставлен по ошибке.
	if isProduction && (kafkaProducer == nil || allowMock) {
		return nil, errors.New("mock backend is forbidden in production: set KAFKA_BROKERS and remove TG_ALLOW_MOCK_BACKEND")
	}
	if kafkaProducer == nil && !allowMock {
		return nil, errors.New("KAFKA_BROKERS is required unless TG_ALLOW_MOCK_BACKEND=true")
	}

	appCtx, appCancel := context.WithCancel(context.Background())
	reading, stopReading := context.WithCancel(appCtx)

	referralUsersPerMonth := 1
	if raw := strings.TrimSpace(os.Getenv("REFERRAL_USERS_PER_MONTH")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			referralUsersPerMonth = n
		}
	}

	app := &App{
		bot:                   bot,
		stateStore:            stateStore,
		backend:               backend,
		kafkaProducer:         kafkaProducer,
		notificationReader:    notificationReader,
		gates:                 newChatGates(),
		placePricing:          placePricing,
		stopCh:                make(chan struct{}),
		ctx:                   appCtx,
		cancel:                appCancel,
		reading:               reading,
		stopReading:           stopReading,
		pgPool:                pgPool,
		documents:             newDocumentsStore(),
		referralUsersPerMonth: referralUsersPerMonth,
	}
	if pgPool != nil {
		app.accounts = accounts.NewRepository(pgPool)
	}
	if pgPool != nil && kafkaProducer != nil {
		app.commandPublisher = outbox.NewCommands(kafkaProducer, pgPool)
	}
	app.site = app.newSiteConfig()
	if strings.TrimSpace(os.Getenv("TG_WEBHOOK_URL")) != "" {
		// ReadTimeout и IdleTimeout закрывают забытые соединения. Ограничения на
		// ответ нет: он уходит, когда сообщение обработано.
		app.webhook = &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 2 * time.Minute}
	}
	return app, nil
}

// telegramAPIBase — адрес Bot API. TELEGRAM_API_BASE нужен для собственного
// сервера Bot API и сквозных тестов.
func telegramAPIBase() string {
	if base := strings.TrimRight(strings.TrimSpace(os.Getenv("TELEGRAM_API_BASE")), "/"); base != "" {
		return base
	}
	return "https://api.telegram.org"
}

var ErrMissingToken = tgbotapi.Error{Message: "TELEGRAM_BOT_TOKEN is not set"}

func (a *App) Run() error {
	log.Printf("[tg-bot] authorized on account @%s", a.bot.Self.UserName)

	if a.notificationReader != nil {
		a.work.Go(func() { a.consumeNotifications(a.reading) })
	}

	go a.gates.cleanLoop(a.ctx)
	go a.checkNamesLoop(a.ctx)
	go a.broadcastLoop(a.ctx)

	// Внутренний HTTP-эндпоинт массовой рассылки (только 127.0.0.1, по токену).
	// Если BROADCAST_TOKEN не задан — эндпоинт не поднимается.
	go a.startBroadcastServer(a.ctx)

	// Публикуем документы (соглашение, оферта, политика) в Telegraph при старте.
	// В фоне, чтобы не задерживать запуск бота. Если не удастся — меню документов
	// сообщит о временной недоступности.
	if a.documents != nil {
		go a.documents.publishUntilDone(a.ctx, newTelegraphClient())
	}

	if webhookURL := strings.TrimSpace(os.Getenv("TG_WEBHOOK_URL")); webhookURL != "" {
		return a.runWebhookMode(webhookURL)
	}

	u := tgbotapi.NewUpdate(0)
	u.Timeout = 60
	u.AllowedUpdates = []string{"message", "callback_query"}

	updates := a.bot.GetUpdatesChan(u)

	for {
		select {
		case update := <-updates:
			a.dispatch(update)

		case <-a.stopCh:
			return nil

		case <-a.ctx.Done():
			return nil
		}
	}
}

// dispatch выполняет одно событие Telegram. Событие, на которое бот уже отвечал,
// пропускается: Telegram присылает его снова, если не дождался ответа.
func (a *App) dispatch(update tgbotapi.Update) {
	defer func() {
		// Сбой на одном сообщении не должен останавливать бота. В режиме webhook
		// Telegram к тому же присылал бы это сообщение снова и снова.
		if v := recover(); v != nil {
			log.Printf("[tg-bot] update %d failed: %v\n%s", update.UpdateID, v, debug.Stack())
		}
	}()
	if a.gates.repeated(update.UpdateID) {
		return
	}
	if update.CallbackQuery != nil {
		a.handleCallbackQuery(a.ctx, update.CallbackQuery)
	}
	if update.Message != nil {
		a.handleUpdate(a.ctx, update)
	}
}

// Stop сначала перестаёт принимать сообщения и даёт закончить начатые, и только
// потом закрывает базу и Kafka. Не принятое Telegram и Kafka отдадут после
// запуска.
func (a *App) Stop() {
	// Через 10 секунд Docker завершит контейнер сам, поэтому запас — две.
	stopCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	if a.stopReading != nil {
		a.stopReading()
	}
	if a.webhook != nil {
		if err := a.webhook.Shutdown(stopCtx); err != nil {
			log.Printf("[tg-bot] webhook shutdown: %v", err)
		}
	}
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	a.work.Wait(stopCtx)

	if a.cancel != nil {
		a.cancel()
	}

	if a.pgPool != nil {
		a.pgPool.Close()
	}

	if a.kafkaProducer != nil {
		if err := a.kafkaProducer.Close(); err != nil {
			log.Printf("[tg-bot] kafka producer close error: %v", err)
		}
	}
}

func (a *App) runWebhookMode(webhookURL string) error {
	secret := webhookSecret(strings.TrimSpace(os.Getenv("TG_WEBHOOK_SECRET")), a.bot.Token)

	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()

	if err := a.setTelegramWebhook(ctx, webhookURL, secret); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/telegram/webhook", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !hmac.Equal([]byte(r.Header.Get("X-Telegram-Bot-Api-Secret-Token")), []byte(secret)) {
			http.NotFound(w, r)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

		var update tgbotapi.Update
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}

		a.dispatch(update)

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	addr := strings.TrimSpace(os.Getenv("TG_WEBHOOK_ADDR"))
	if addr == "" {
		addr = ":8085"
	}

	srv := a.webhook
	srv.Addr, srv.Handler = addr, mux

	log.Printf("[tg-bot] webhook mode enabled url=%s addr=%s", webhookURL, addr)

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}

func (a *App) setTelegramWebhook(ctx context.Context, webhookURL string, secret string) error {
	payload := map[string]any{
		"url": webhookURL,
		// Сообщения, которые пришли, пока бот перезапускался, — чьи-то нажатия и
		// переходы по ссылкам друзей: Telegram хранит их до суток, и бот
		// выполняет их после запуска.
		"drop_pending_updates": false,
		"allowed_updates":      []string{"message", "callback_query"},
		"secret_token":         secret,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal telegram webhook payload: %w", err)
	}

	apiURL := fmt.Sprintf("%s/bot%s/setWebhook", telegramAPIBase(), a.bot.Token)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create telegram setWebhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.bot.Client.Do(req)
	if err != nil {
		return fmt.Errorf("telegram setWebhook request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram setWebhook failed status=%d body=%s", resp.StatusCode, string(respBody))
	}

	var telegramResp struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}

	if err := json.Unmarshal(respBody, &telegramResp); err != nil {
		return fmt.Errorf("decode telegram setWebhook response: %w", err)
	}

	if !telegramResp.OK {
		if telegramResp.Description == "" {
			telegramResp.Description = "unknown telegram setWebhook error"
		}
		return errors.New(telegramResp.Description)
	}

	return nil
}
