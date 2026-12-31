package tg_bot_gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/jackc/pgx/v5"
)

// notificationWorkers — по одному на партицию tg.notifications: сообщение,
// которое пока не отправить, задерживает только людей своей партиции.
const notificationWorkers = 6

func (a *App) consumeNotifications(ctx context.Context) {
	log.Println("[tg-bot] starting kafka tg.notifications consumer...")

	err := commonkafka.RunConsumerPool(
		ctx,
		a.notificationReader,
		notificationWorkers,
		"tg-bot-gateway",
		func(ctx context.Context, msg commonkafka.Message) error {
			var notif kafkacontracts.TgNotification
			if err := json.Unmarshal(msg.Value, &notif); err != nil {
				log.Printf("[tg-bot] invalid tg notification message: %v", err)
				return commonkafka.ErrSkip
			}
			return a.deliverOnce(ctx, msg, &notif)
		},
		a.kafkaProducer,
		commonkafka.TopicTgNotificationsDLT,
	)
	if err != nil {
		log.Printf("[tg-bot] kafka notifications consumer stopped: %v", err)
	}
}

// deliverOnce не отправляет одно уведомление дважды. Kafka отдаёт прочитанное
// ещё раз, когда разделы делят заново или отметка о прочтении не дошла, а
// публикатор — когда упал, не успев отметить событие: человек получил бы второе
// «Оплата прошла». У подсказок и кодов входа свой учёт отправки.
func (a *App) deliverOnce(ctx context.Context, msg commonkafka.Message, n *kafkacontracts.TgNotification) error {
	if a.pgPool == nil || n.NudgeID != 0 || n.SiteRequest != "" {
		return a.sendKafkaNotificationToUser(ctx, n)
	}
	id := outbox.MessageID(msg, "", "", "", "")
	done, err := outbox.IsProcessed(ctx, a.pgPool, "tg-bot-gateway", id)
	if err != nil {
		return err
	}
	if done {
		return nil
	}
	if err := a.sendKafkaNotificationToUser(ctx, n); err != nil {
		return err
	}
	// Сообщение уже у человека: из-за неудачной отметки повторять его нельзя.
	if err := pgx.BeginFunc(ctx, a.pgPool, func(tx pgx.Tx) error {
		_, err := outbox.MarkProcessed(ctx, tx, "tg-bot-gateway", id, "tg.notification")
		return err
	}); err != nil {
		log.Printf("[tg-bot] notification is sent but not marked: %v", err)
	}
	return nil
}

func (a *App) sendKafkaNotificationToUser(ctx context.Context, n *kafkacontracts.TgNotification) error {
	if n == nil {
		return nil
	}
	if n.NudgeID != 0 {
		return a.deliverNudge(ctx, n)
	}
	if n.SiteRequest != "" {
		return a.deliverSiteCode(ctx, n.SiteRequest)
	}

	// n.TelegramID — номер аккаунта. Без привязанного Telegram писать некуда:
	// человек видит результат на сайте.
	chatID := n.TelegramID
	if a.accounts != nil {
		id, ok, err := a.accounts.ChatID(ctx, n.TelegramID)
		if err != nil {
			return fmt.Errorf("resolve notification chat: %w", err)
		}
		if !ok {
			return nil
		}
		chatID = id
	}

	msg := tgbotapi.NewMessage(chatID, n.Message)
	if n.ParseMode != "" {
		msg.ParseMode = n.ParseMode
	}

	// PayURL имеет приоритет: показываем inline-кнопку «Оплатить» (с reply-меню
	// в одном сообщении её совмещать нельзя — Telegram-ограничение).
	if strings.TrimSpace(n.PayURL) != "" {
		msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(
			tgbotapi.NewInlineKeyboardRow(
				tgbotapi.NewInlineKeyboardButtonURL("💳 Оплатить", n.PayURL),
			),
		)
	} else if len(n.Buttons) > 0 {
		msg.ReplyMarkup = notificationButtons(n.Buttons)
	} else {
		switch n.Keyboard {
		case kafkacontracts.TgKeyboardMainMenu:
			msg.ReplyMarkup = mainMenuKeyboard()
		case kafkacontracts.TgKeyboardBuyMenu:
			msg.ReplyMarkup = buyMenuKeyboard()
		case kafkacontracts.TgKeyboardTrialOrBuy:
			msg.ReplyMarkup = trialOrBuyKeyboard()
		case kafkacontracts.TgKeyboardMySubscriptionConfig:
			msg.ReplyMarkup = mySubKeyboardWithConfig()
		case kafkacontracts.TgKeyboardMainMenuWithBack:
			msg.ReplyMarkup = mainMenuWithBackKeyboard()
		case kafkacontracts.TgKeyboardPaymentMethod:
			msg.ReplyMarkup = paymentMethodKeyboard()
		}
	}

	return a.sendNotification(ctx, msg)
}

// sendNotification отправляет уведомление и решает, что делать, если Telegram
// его не принял. Очередь общая на многих людей, поэтому ждать можно только
// тогда, когда не отправилось бы и следующее.
func (a *App) sendNotification(ctx context.Context, msg tgbotapi.MessageConfig) error {
	_, sendErr := a.bot.Send(msg)
	if sendErr == nil {
		return nil
	}
	if undeliverableTelegramError(sendErr) {
		// Пользователь заблокировал бота, удалил аккаунт или чата нет: повтор
		// ничего не изменит, и сохранять сообщение незачем.
		log.Printf("[tg-bot] notification to user %d dropped as undeliverable: %v", msg.ChatID, sendErr)
		a.noteUndeliverable(ctx, msg.ChatID, sendErr)
		return nil
	}
	err := fmt.Errorf("send telegram notification: %w", sendErr)
	switch outcome, reason, retry := classifySend(sendErr); outcome {
	case sendNotAccepted:
		// Ограничение частоты или нет связи: сообщение не дошло и не потеряно.
		if reason != "rate_limited" {
			retry = 0
		}
		return commonkafka.Postpone(err, retry)
	case sendRejected:
		if botRefused(sendErr) {
			return commonkafka.Postpone(err, time.Minute)
		}
		if msg.ParseMode != "" {
			// Чаще всего Telegram отвергает разметку. Текст важнее оформления.
			log.Printf("[tg-bot] notification to user %d is sent as plain text: %v", msg.ChatID, sendErr)
			msg.ParseMode = ""
			return a.sendNotification(ctx, msg)
		}
		return commonkafka.Reject(err)
	default:
		// Сбой у Telegram или ответ потерян. Если бот не отвечает и на простой
		// вопрос, дело не в сообщении.
		if _, pingErr := a.bot.GetMe(); pingErr != nil {
			return commonkafka.Postpone(err, 0)
		}
		return err
	}
}

// botRefused — Telegram отказывает самому боту: неверный или отозванный токен.
func botRefused(err error) bool {
	var api *tgbotapi.Error
	return errors.As(err, &api) && (api.Code == 401 || api.Code == 404)
}

// undeliverableTelegramError отличает временный сбой (сеть, 5xx, флуд-лимит)
// от постоянного, который не исправится сам никогда. Повторять доставку во
// втором случае бессмысленно: адресат недоступен навсегда.
func undeliverableTelegramError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{
		"bot was blocked by the user",
		"user is deactivated",
		"chat not found",
		"peer_id_invalid",
		"user_is_blocked",
		"bot can't initiate conversation",
		"chat_write_forbidden",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}
