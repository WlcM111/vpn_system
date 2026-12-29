package user_subscription

import (
	"context"
	"log/slog"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/nudges"
)

const (
	nudgeWorkerInterval = 30 * time.Second
	nudgeBatch          = 50
)

// RunNudgeWorker ставит в очередь помощь с подключением и подсказки пробного
// периода, когда подошёл их срок. Условия и единственность отправки —
// internal/nudges; несколько копий сервиса не мешают друг другу.
func RunNudgeWorker(ctx context.Context, svc *Service) {
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			passCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			if n, err := svc.ProcessNudges(passCtx, time.Now().UTC()); err != nil && ctx.Err() == nil {
				slog.Error("nudges pass failed", "err", err)
			} else if n > 0 {
				slog.Info("nudges queued", "count", n)
			}
			cancel()
			timer.Reset(nudgeWorkerInterval)
		}
	}
}

// ProcessNudges — один проход. Возвращает число сообщений, отданных боту.
func (s *Service) ProcessNudges(ctx context.Context, now time.Time) (int, error) {
	if err := nudges.CloseAbandoned(ctx, s.repo.pool, now); err != nil {
		return 0, err
	}
	queued := 0
	for {
		n, claimed, err := s.processNudgeBatch(ctx, now)
		if err != nil {
			return queued, err
		}
		queued += n
		if claimed < nudgeBatch {
			return queued, nil
		}
	}
}

func (s *Service) processNudgeBatch(ctx context.Context, now time.Time) (queued, claimed int, err error) {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	due, err := nudges.ClaimDueTx(ctx, tx, now, nudgeBatch)
	if err != nil {
		return 0, 0, err
	}
	for _, n := range due {
		facts, err := nudges.LoadFactsTx(ctx, tx, n.ID)
		if err != nil {
			return 0, 0, err
		}
		switch d := nudges.Decide(facts, now); d.Action {
		case nudges.Wait:
			err = nudges.PostponeTx(ctx, tx, n.ID, d.Reason, now.Add(d.Delay))
		case nudges.Skip:
			err = nudges.SkipTx(ctx, tx, n.ID, d.Reason)
		case nudges.Send:
			text, buttons := nudges.Message(facts, now)
			if err = nudges.QueueTx(ctx, tx, n.ID); err != nil {
				return 0, 0, err
			}
			err = s.notifyTx(ctx, tx, kafkacontracts.TgNotification{
				TelegramID: n.AccountID,
				ParseMode:  "Markdown",
				Message:    text,
				Buttons:    buttons,
				NudgeID:    n.ID,
			})
			queued++
		}
		if err != nil {
			return 0, 0, err
		}
	}
	return queued, len(due), tx.Commit(ctx)
}
