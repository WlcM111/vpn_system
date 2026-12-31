package user_subscription

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	commonmetrics "vpn-platform/internal/common/metrics"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Места под устройства: оплата и регулярная работа. Правила — internal/devices.
// ============================================================================

const (
	deviceWorkerInterval = 5 * time.Minute
	deviceBatch          = 200
)

// sharedNoticeDays — за сколько дней до отключения прежнего общего ключа
// напомнить тем, кто им ещё пользуется.
var sharedNoticeDays = []int{7, 1}

// handleDevicePlacesPaid добавляет или продлевает оплаченные места.
func (s *Service) handleDevicePlacesPaid(ctx context.Context, event *kafkacontracts.BillingPaymentSucceededEvent) error {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if event.TelegramID, err = accounts.EnsureTx(ctx, tx, event.TelegramID); err != nil {
		return err
	}
	// Строка подписки — общий замок всех изменений устройств и мест.
	if _, err := s.repo.GetStatusTx(ctx, tx, event.TelegramID, s.defaultCountry); err != nil {
		return err
	}
	now := time.Now().UTC()
	applied, err := devices.ApplyPlacesTx(ctx, tx, event.TelegramID, event.Places, event.PaymentID, now)
	if err != nil {
		return err
	}
	if !applied {
		commonmetrics.SubscriptionActivationsTotal.WithLabelValues(activationPlaces, "duplicate").Inc()
		slog.Info("duplicate device places payment ignored", "telegram_id", event.TelegramID, "payment_id", event.PaymentID)
		return tx.Commit(ctx)
	}
	view, err := devices.Load(ctx, tx, devices.DefaultPricing, event.TelegramID, now)
	if err != nil {
		return err
	}

	var sb strings.Builder
	sb.WriteString("✅ Оплата прошла успешно.\n\n")
	if !view.Live {
		sb.WriteString("Место для устройства сохранено. Оно заработает, как только вы продлите подписку.")
	} else {
		fmt.Fprintf(&sb, "Мест для устройств в подписке: *%d*, свободно: *%d*.", view.Limit, view.Free())
		if n := len(view.Places); n > 0 {
			first, last := view.Places[0].PaidUntil, view.Places[n-1].PaidUntil
			fmt.Fprintf(&sb, "\nМеста сверх тарифа оплачены до *%s*.", first.Format("02.01.2006"))
			if last.Sub(first) >= 24*time.Hour {
				sb.WriteString(" Это ближайший срок: у остальных он позже.")
			}
		}
		if view.Free() > 0 {
			sb.WriteString("\n\nДобавьте подписку на новое устройство — место оно займёт само.")
		}
	}
	if err := s.notifyTx(ctx, tx, kafkacontracts.TgNotification{
		TelegramID: event.TelegramID,
		ParseMode:  "Markdown",
		Message:    sb.String(),
		Buttons: []kafkacontracts.TgInlineButton{
			{Text: "📲 Подключиться", Action: kafkacontracts.TgActionConnect}, kafkacontracts.DevicesButton,
		},
	}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	commonmetrics.SubscriptionActivationsTotal.WithLabelValues(activationPlaces, "applied").Inc()
	slog.Info("device places paid", "telegram_id", event.TelegramID, "payment_id", event.PaymentID, "limit", view.Limit)
	return nil
}

// placesNoteTx напоминает, что места сверх тарифа кончаются раньше подписки:
// бесплатный месяц их не продлевает.
func (s *Service) placesNoteTx(ctx context.Context, tx pgx.Tx, accountID int64, until time.Time) (string, error) {
	places, err := devices.LoadPlaces(ctx, tx, accountID, time.Now().UTC())
	if err != nil {
		return "", err
	}
	short, first := 0, until
	for _, p := range places {
		if p.PaidUntil.After(time.Now()) && until.Sub(p.PaidUntil) > 24*time.Hour {
			short++
			if p.PaidUntil.Before(first) {
				first = p.PaidUntil
			}
		}
	}
	if short == 0 {
		return "", nil
	}
	return fmt.Sprintf("\n\nМеста для устройств сверх тарифа (%d) оплачены до *%s*. Продлить их можно в разделе «📱 Управление устройствами».",
		short, first.Format("02.01.2006")), nil
}

// RunDeviceWorker следит, чтобы устройств было не больше, чем мест, и завершает
// переход с общего ключа. Блокирующий вызов.
func RunDeviceWorker(ctx context.Context, svc *Service) {
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			passCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
			if err := svc.ProcessDevices(passCtx, time.Now().UTC()); err != nil && ctx.Err() == nil {
				slog.Error("devices pass failed", "err", err)
			}
			cancel()
			timer.Reset(deviceWorkerInterval)
		}
	}
}

// ProcessDevices — один проход.
func (s *Service) ProcessDevices(ctx context.Context, now time.Time) error {
	if devices.LimitEnabled() {
		if err := s.enforceDeviceLimits(ctx, now); err != nil {
			return err
		}
		if err := s.retireSharedKeys(ctx, now); err != nil {
			return err
		}
	}
	return pgx.BeginFunc(ctx, s.repo.pool, func(tx pgx.Tx) error { return devices.CleanupTx(ctx, tx, now) })
}

// enforceDeviceLimits: место закончилось — последнее добавленное устройство
// остаётся без доступа, а человек узнаёт, какое и что с этим делать.
func (s *Service) enforceDeviceLimits(ctx context.Context, now time.Time) error {
	ids, err := devices.OverLimit(ctx, s.repo.pool, now, deviceBatch)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := s.enforceDeviceLimit(ctx, id, now); err != nil {
			if ctx.Err() != nil {
				return err
			}
			slog.Error("enforce device limit failed", "telegram_id", id, "err", err)
		}
	}
	return nil
}

func (s *Service) enforceDeviceLimit(ctx context.Context, accountID int64, now time.Time) error {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	displaced, err := devices.EnforceTx(ctx, tx, accountID, now)
	if err != nil || len(displaced) == 0 {
		return err
	}
	if err := devices.PublishChangedTx(ctx, tx, accountID, "place_expired"); err != nil {
		return err
	}
	names := make([]string, 0, len(displaced))
	for _, d := range displaced {
		names = append(names, "• "+d.Describe())
	}
	// Подписка закончилась вместе с местом — об этом человеку уже пишут, а
	// про устройство ему сейчас неважно.
	sub, err := devices.LoadSubscription(ctx, tx, accountID)
	if err != nil {
		return err
	}
	if sub.Live(now) {
		if err := s.notifyTx(ctx, tx, kafkacontracts.TgNotification{
			TelegramID: accountID,
			Message: "📱 Оплаченное место для устройства закончилось. Без доступа осталось:\n" + strings.Join(names, "\n") +
				"\n\nЧтобы вернуть его, добавьте место или отключите другое устройство.",
			Buttons: []kafkacontracts.TgInlineButton{kafkacontracts.DevicesButton},
		}); err != nil {
			return err
		}
	}
	slog.Info("devices left without a place", "telegram_id", accountID, "count", len(displaced))
	return tx.Commit(ctx)
}

// retireSharedKeys напоминает о смене ключа и отключает общие, когда срок вышел.
func (s *Service) retireSharedKeys(ctx context.Context, now time.Time) error {
	policy, err := devices.LoadPolicy(ctx, s.repo.pool)
	if err != nil {
		return err
	}
	for _, days := range sharedNoticeDays {
		if err := s.batches(ctx, func(tx pgx.Tx) (int, error) {
			ids, err := devices.SharedNoticesTx(ctx, tx, now, days, deviceBatch)
			if err != nil {
				return 0, err
			}
			for _, id := range ids {
				if err := s.notifyTx(ctx, tx, kafkacontracts.TgNotification{
					TelegramID: id,
					ParseMode:  "Markdown",
					Message:    sharedKeyText(policy.SharedUntil),
					Buttons: []kafkacontracts.TgInlineButton{
						{Text: "📲 Подключиться", Action: kafkacontracts.TgActionConnect}, kafkacontracts.DevicesButton,
						{Text: "💬 Поддержка", Action: kafkacontracts.TgActionSupport},
					},
				}); err != nil {
					return 0, err
				}
			}
			return len(ids), nil
		}); err != nil {
			return err
		}
	}
	return s.batches(ctx, func(tx pgx.Tx) (int, error) {
		ids, err := devices.RetireSharedTx(ctx, tx, now, deviceBatch)
		if err != nil {
			return 0, err
		}
		for _, id := range ids {
			if err := devices.PublishChangedTx(ctx, tx, id, "shared_key_retired"); err != nil {
				return 0, err
			}
		}
		if len(ids) > 0 {
			slog.Info("shared keys retired", "count", len(ids))
		}
		return len(ids), nil
	})
}

func sharedKeyText(until time.Time) string {
	return "📱 *Обновите подписку в приложении*\n\n" +
		"Теперь у каждого устройства свой доступ. Прежний общий ключ, которым ещё пользуется одно из ваших устройств, перестанет работать *" +
		until.Format("02.01.2006") + "*.\n\n" +
		"На каждом своём устройстве откройте приложение и обновите в нём подписку House VPN (в v2RAGE — список серверов). " +
		"Если само приложение давно не обновлялось, сначала обновите его в магазине.\n\n" +
		"Streisand больше не подойдёт: он не передаёт номер устройства. Вместо него возьмите v2RAGE, Happ или INCY — кнопка «Подключиться».\n\n" +
		"В подписку входит " + pluralDevices(devices.Included) + "."
}

func pluralDevices(n int) string {
	word := "устройств"
	switch {
	case n%100 >= 11 && n%100 <= 14:
	case n%10 == 1:
		word = "устройство"
	case n%10 >= 2 && n%10 <= 4:
		word = "устройства"
	}
	return fmt.Sprintf("%d %s", n, word)
}

// batches повторяет шаг отдельными короткими транзакциями, пока есть что делать.
func (s *Service) batches(ctx context.Context, step func(tx pgx.Tx) (int, error)) error {
	for {
		var n int
		if err := pgx.BeginFunc(ctx, s.repo.pool, func(tx pgx.Tx) (err error) {
			n, err = step(tx)
			return err
		}); err != nil {
			return err
		}
		if n < deviceBatch {
			return nil
		}
	}
}
