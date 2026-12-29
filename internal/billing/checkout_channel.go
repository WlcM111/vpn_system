package billing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/billing/platega"
	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Канал заказа: бот или сайт.
//
// На сайте разрешена только Platega. Правило проверяется трижды: web-gateway не
// умеет запросить другой способ, billing отклоняет такую команду здесь, а база
// не примет строку (chk_payments_web_provider). Канал берётся из команды
// сервиса, а не из данных пользователя.
//
// Боту ход оплаты приходит сообщениями. Покупатель с сайта смотрит на страницу
// заказа, поэтому сообщений о счёте и его отмене для веб-заказа нет: страница
// читает billing_checkout_requests и payments. О выданной подписке
// user-subscription-service сообщает в Telegram, если он привязан.
// ============================================================================

const (
	channelBot = string(kafkacontracts.CheckoutChannelBot)
	channelWeb = string(kafkacontracts.CheckoutChannelWeb)

	checkoutCreated     = "created"
	checkoutReused      = "reused"
	checkoutInFlight    = "in_flight"
	checkoutUnavailable = "unavailable"
	checkoutRejected    = "rejected"
)

// normalizeChannel приводит канал команды к известному значению. Пустое
// значение — команда бота, отправленная до появления сайта.
func normalizeChannel(c kafkacontracts.CheckoutChannel) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(string(c))) {
	case "", channelBot:
		return channelBot, true
	case channelWeb:
		return channelWeb, true
	default:
		return "", false
	}
}

// rejectWebProvider — команда с сайта на оплату не через Platega. Штатный код
// такую не создаёт, поэтому она уходит в DLT на разбор, а сайт получает отказ.
func (s *Service) rejectWebProvider(ctx context.Context, cmd *kafkacontracts.CreateSubscriptionCheckoutCommand, commandID string) error {
	slog.Error("billing: web checkout with a forbidden payment provider rejected",
		"telegram_id", cmd.TelegramID, "provider", truncateText(string(cmd.PaymentProvider), 32))
	if err := s.repo.RecordCheckoutOutcome(ctx, commandID, cmd.TelegramID, "", checkoutRejected); err != nil {
		return err
	}
	return fmt.Errorf("%w: web checkout accepts platega only", commonkafka.ErrSkip)
}

func (s *Service) recordReserveOutcome(ctx context.Context, commandID string, telegramID int64, orderID string, res *reserveResult) error {
	switch res.Outcome {
	case reserveReused:
		return s.repo.RecordCheckoutOutcome(ctx, commandID, telegramID, res.Existing.OrderID, checkoutReused)
	case reserveInFlight:
		return s.repo.RecordCheckoutOutcome(ctx, commandID, telegramID, res.Existing.OrderID, checkoutInFlight)
	default:
		return s.repo.RecordCheckoutOutcome(ctx, commandID, telegramID, orderID, checkoutCreated)
	}
}

// notifyOrderTx отправляет сообщение о ходе оплаты в Telegram. Для заказа с
// сайта ничего не делает: его ход показывает страница заказа.
func (s *Service) notifyOrderTx(ctx context.Context, tx pgx.Tx, channel string, n *kafkacontracts.TgNotification) error {
	if channel == channelWeb {
		return nil
	}
	return s.publishNotificationTx(ctx, tx, n)
}

// plategaBuyerEmail — значение metadata.user_email. Для аккаунта с Telegram —
// {telegram_id}@telegram.org, как предписывает документация Platega. У
// аккаунта без Telegram передаётся подтверждённая почта: числового Telegram ID
// у него нет, а придумывать его нельзя.
func (s *Service) plategaBuyerEmail(ctx context.Context, accountID int64) (string, error) {
	telegramID, email, err := s.repo.BuyerIdentity(ctx, accountID)
	if err != nil {
		return "", err
	}
	if telegramID != 0 {
		return platega.UserEmailForTelegram(telegramID), nil
	}
	if email != "" {
		return email, nil
	}
	return "", fmt.Errorf("account %d has neither telegram nor email", accountID)
}

// RecordCheckoutOutcome сохраняет ответ на команду сайта. Повтор команды не
// меняет первый ответ.
func (r *Repository) RecordCheckoutOutcome(ctx context.Context, commandID string, telegramID int64, orderID, outcome string) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO billing_checkout_requests (command_id, telegram_id, order_id, outcome)
		VALUES ($1, $2, NULLIF($3, ''), $4)
		ON CONFLICT (command_id) DO NOTHING
	`, commandID, telegramID, orderID, outcome)
	if err != nil {
		return fmt.Errorf("record checkout outcome: %w", err)
	}
	return nil
}

// BuyerIdentity возвращает Telegram ID и почту аккаунта. Если записи ещё нет
// (пользователь бота до появления аккаунтов), ID аккаунта и есть Telegram ID.
func (r *Repository) BuyerIdentity(ctx context.Context, accountID int64) (int64, string, error) {
	var telegramID int64
	var email string
	err := r.pool.QueryRow(ctx, `
		SELECT COALESCE(telegram_id, 0), COALESCE(email, '')
		FROM accounts
		WHERE account_id = $1
	`, accountID).Scan(&telegramID, &email)
	if errors.Is(err, pgx.ErrNoRows) && accounts.IsTelegramID(accountID) {
		return accountID, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("load buyer identity: %w", err)
	}
	return telegramID, email, nil
}
