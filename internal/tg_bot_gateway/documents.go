package tg_bot_gateway

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"vpn-platform/internal/legal"
)

// ============================================================================
// Хранилище ссылок на документы (Пользовательское соглашение, Публичная оферта,
// Политика конфиденциальности), опубликованные в Telegraph.
//
// При старте бота тексты из internal/legal публикуются как Telegraph-страницы (до
// первого успеха), а их URL кэшируются здесь. Меню «Описание услуг» отдаёт
// пользователю эти ссылки.
//
// Потокобезопасно: создаётся один раз при старте (запись), читается из обработчиков
// (чтение) — защищено sync.RWMutex.
// ============================================================================

// documentsStore хранит URL опубликованных документов.
type documentsStore struct {
	mu         sync.RWMutex
	ready      bool
	userURL    string // Пользовательское соглашение
	offerURL   string // Публичная оферта
	privacyURL string // Политика конфиденциальности
	refundURL  string // Политика возврата
}

// newDocumentsStore создаёт пустое хранилище.
func newDocumentsStore() *documentsStore {
	return &documentsStore{}
}

// publishUntilDone публикует документы, повторяя попытки: Telegraph бывает
// недоступен, а без ссылок раздел с документами не работает.
func (d *documentsStore) publishUntilDone(ctx context.Context, tg *telegraphClient) {
	for wait := documentsRetry; ; wait = min(2*wait, 15*time.Minute) {
		err := d.publishAll(ctx, tg)
		if err == nil {
			return
		}
		log.Printf("[tg-bot] telegraph: %v; next try in %s", err, wait)
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// documentsRetry — первая пауза между попытками.
const documentsRetry = 30 * time.Second

// publishAll публикует документы в Telegraph и сохраняет их URL. До первого
// успеха меню документов сообщает о временной недоступности.
func (d *documentsStore) publishAll(ctx context.Context, tg *telegraphClient) error {
	if err := tg.createAccount(ctx, "HouseVPN", "House VPN"); err != nil {
		return fmt.Errorf("create account: %w", err)
	}

	userURL, err := tg.createPage(ctx, "Пользовательское соглашение", "House VPN", legal.UserAgreement())
	if err != nil {
		return fmt.Errorf("publish user agreement: %w", err)
	}

	offerURL, err := tg.createPage(ctx, "Публичная оферта", "House VPN", legal.PublicOffer())
	if err != nil {
		return fmt.Errorf("publish public offer: %w", err)
	}

	privacyURL, err := tg.createPage(ctx, "Политика конфиденциальности", "House VPN", legal.PrivacyPolicy())
	if err != nil {
		return fmt.Errorf("publish privacy policy: %w", err)
	}

	refundURL, err := tg.createPage(ctx, "Политика возврата", "House VPN", legal.RefundPolicy())
	if err != nil {
		return fmt.Errorf("publish refund policy: %w", err)
	}

	d.mu.Lock()
	d.userURL = userURL
	d.offerURL = offerURL
	d.privacyURL = privacyURL
	d.refundURL = refundURL
	d.ready = true
	d.mu.Unlock()

	log.Printf("[tg-bot] telegraph documents published: agreement=%s offer=%s privacy=%s refund=%s",
		userURL, offerURL, privacyURL, refundURL)
	return nil
}

// links возвращает URL документов и флаг готовности.
func (d *documentsStore) links() (userURL, offerURL, privacyURL, refundURL string, ready bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.userURL, d.offerURL, d.privacyURL, d.refundURL, d.ready
}
