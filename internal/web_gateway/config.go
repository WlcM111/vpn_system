// Package web_gateway — сайт House VPN: страницы и API для браузера.
//
// Сервис не решает, кому дать доступ и сколько стоит подписка. Он определяет,
// кто перед ним (сессия), отправляет те же команды, что и бот, и показывает
// результат из общей базы.
package web_gateway

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/webauth"
)

// Config — настройки сервиса.
type Config struct {
	// PublicURL — адрес сайта без косой черты в конце. С ним сверяется Origin.
	PublicURL string
	Keys      *webauth.Keys
	// BotUsername — имя бота для ссылок (без @).
	BotUsername string
	// SubscriptionBaseURL — начало личной ссылки, как у user-subscription.
	SubscriptionBaseURL string
	StaticDir           string
	SupportEmail        string
	SupportTelegram     string
	UsersPerMonth       int
	// TrialNetworkLimit — сколько пробных периодов без Telegram можно начать из
	// одной сети за сутки.
	TrialNetworkLimit int
	// PlacePricing — цена места под устройство: та же, что у billing.
	PlacePricing devices.Pricing
	Mail         MailConfig
}

// trialDays — пробный период, который обещают тексты сайта.
const trialDays = 7

var telegramNameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{3,31}$`)

// LoadConfig читает окружение. Все ошибки возвращаются сразу: сервис с
// неполной настройкой не должен запускаться.
func LoadConfig() (Config, error) {
	var errs []error
	env := func(key string) string { return strings.TrimSpace(os.Getenv(key)) }
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	cfg := Config{
		PublicURL:           strings.TrimRight(env("WEB_PUBLIC_URL"), "/"),
		BotUsername:         strings.TrimPrefix(env("WEB_BOT_USERNAME"), "@"),
		SubscriptionBaseURL: env("SUBSCRIPTION_PUBLIC_BASE_URL"),
		StaticDir:           env("WEB_STATIC_DIR"),
		SupportEmail:        env("SUPPORT_EMAIL"),
		SupportTelegram:     strings.TrimPrefix(env("SUPPORT_TELEGRAM"), "@"),
		UsersPerMonth:       envInt("REFERRAL_USERS_PER_MONTH", 1),
		TrialNetworkLimit:   envInt("WEB_TRIAL_NETWORK_LIMIT", 30),
		Mail: MailConfig{
			APIBase:  env("MAIL_API_BASE"),
			APIKey:   env("MAIL_API_KEY"),
			From:     env("MAIL_FROM"),
			FromName: env("MAIL_FROM_NAME"),
		},
	}
	if u, err := url.Parse(cfg.PublicURL); err != nil || u.Scheme != "https" || u.Host == "" || u.Path != "" {
		fail("WEB_PUBLIC_URL must look like https://house.example.com")
	}
	keys, err := webauth.NewKeys(env("HOUSE_WEB_SECRET"))
	if err != nil {
		errs = append(errs, err)
	}
	cfg.Keys = keys
	if !telegramNameRe.MatchString(cfg.BotUsername) {
		fail("WEB_BOT_USERNAME must be the bot name without @")
	}
	if u, err := url.Parse(cfg.SubscriptionBaseURL); err != nil || u.Host == "" || !strings.HasSuffix(cfg.SubscriptionBaseURL, "/") {
		fail("SUBSCRIPTION_PUBLIC_BASE_URL must be a URL ending with /")
	}
	if !telegramNameRe.MatchString(cfg.SupportTelegram) {
		fail("SUPPORT_TELEGRAM must be a Telegram name: the site shows how to get help")
	}
	if _, err := accounts.ParseEmail(cfg.SupportEmail); err != nil {
		fail("SUPPORT_EMAIL must be an email address: the site shows how to get help")
	}
	if cfg.PlacePricing, err = devices.LoadPricing(); err != nil {
		errs = append(errs, err)
	}
	if envInt("TRIAL_DAYS", trialDays) != trialDays {
		fail("TRIAL_DAYS must be %d: the site promises exactly this trial period", trialDays)
	}
	if cfg.StaticDir == "" {
		cfg.StaticDir = "/app/web"
	}
	if err := cfg.Mail.validate(); err != nil {
		errs = append(errs, err)
	}
	return cfg, errors.Join(errs...)
}

func envInt(key string, fallback int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key))); err == nil && n > 0 {
		return n
	}
	return fallback
}
