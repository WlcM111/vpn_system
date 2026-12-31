package devices

import (
	"context"
	"fmt"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Действия владельца — одни и те же для бота и сайта. Каждое — одна транзакция:
// изменение и событие оркестратору записываются вместе, поэтому ключи не могут
// остаться на узлах у отключённого устройства.
// ============================================================================

// Beginner — пул соединений.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Disconnect отключает устройство: ключи снимаются, место освобождается, цена
// подписки не меняется.
func Disconnect(ctx context.Context, db Beginner, accountID, deviceID int64, actor string) (*Device, error) {
	return change(ctx, db, accountID, deviceID, "disconnected", func(tx pgx.Tx, now time.Time) (*Device, error) {
		return DisconnectTx(ctx, tx, accountID, deviceID, actor, now)
	})
}

// Restore возвращает отключённое устройство на свободное место.
func Restore(ctx context.Context, db Beginner, accountID, deviceID int64, actor string) (*Device, error) {
	return change(ctx, db, accountID, deviceID, "restored", func(tx pgx.Tx, now time.Time) (*Device, error) {
		return RestoreTx(ctx, tx, accountID, deviceID, actor, now)
	})
}

func change(ctx context.Context, db Beginner, accountID, deviceID int64, reason string, act func(tx pgx.Tx, now time.Time) (*Device, error)) (*Device, error) {
	var d *Device
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) (err error) {
		if d, err = act(tx, time.Now().UTC()); err != nil {
			return err
		}
		return PublishChangedTx(ctx, tx, accountID, reason)
	})
	if err != nil && !IsUserError(err) {
		return nil, fmt.Errorf("device %d %s: %w", deviceID, reason, err)
	}
	return d, err
}

// SetRenewal исключает одно место из следующих оплат (renew=false) или
// возвращает его.
func SetRenewal(ctx context.Context, db Beginner, accountID int64, renew bool, actor string) (*Place, error) {
	var p *Place
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) (err error) {
		if renew {
			p, err = KeepPlaceTx(ctx, tx, accountID, actor, time.Now().UTC())
		} else {
			p, err = DropPlaceTx(ctx, tx, accountID, actor, time.Now().UTC())
		}
		return err
	})
	return p, err
}

// PublishChangedTx сообщает оркестратору, что состав устройств изменился. Какие
// ключи снять и выдать, он решает сам — по таблице устройств.
func PublishChangedTx(ctx context.Context, tx pgx.Tx, accountID int64, reason string) error {
	key := fmt.Sprintf("%d", accountID)
	event := kafkacontracts.SubscriptionDevicesChangedEvent{
		Type: kafkacontracts.SubscriptionEventDevicesChanged, TelegramID: accountID, Reason: reason, ChangedAt: time.Now().UTC(),
	}
	return outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "subscription", AggregateID: key, Topic: commonkafka.TopicSubscriptionEvents, MessageKey: key,
		EventType: string(event.Type), Payload: &event,
	})
}
