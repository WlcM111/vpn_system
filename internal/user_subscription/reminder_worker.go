package user_subscription

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Воркер напоминаний об истечении подписки.
//
// Периодически сканирует активные подписки и шлёт пользователю напоминания:
//   • Платная подписка (status='active'): за 7, 3, 1 день до конца и в момент
//     окончания. К каждому — кнопка «Купить подписку».
//   • Пробный период (status='trial'): только за 1 день до конца и в момент
//     окончания, с текстом про окончание пробного периода и кнопкой покупки.
//
// Об окончании обычно успевает написать sweep-воркер: он закрывает подписку
// через 15–20 минут, а этот воркер работает раз в час. Здесь веха expired
// остаётся для подписок с автопродлением, которые ждут биллинг дольше.
//
// Дедупликация: в user_subscriptions есть last_reminder_stage и reminder_anchor_at.
// last_reminder_stage хранит последнюю отправленную «веху» ('d7'/'d3'/'d1'/'expired'),
// reminder_anchor_at — на какой expires_at эти вехи навешаны. При продлении
// expires_at меняется → воркер сбрасывает стадию и начинает цикл заново.
// ============================================================================

// reminderCandidate — строка из выборки кандидатов на напоминание.
type reminderCandidate struct {
	TelegramID        int64
	Status            string
	ExpiresAt         time.Time
	LastReminderStage string // может быть пустым
	ReminderAnchorSet bool
	ReminderAnchorAt  time.Time
}

// reminderStage — веха напоминания.
type reminderStage string

const (
	stageNone    reminderStage = ""
	stageD7      reminderStage = "d7"
	stageD3      reminderStage = "d3"
	stageD1      reminderStage = "d1"
	stageExpired reminderStage = "expired"
)

// RunExpirationReminderWorker периодически проверяет подписки и шлёт напоминания.
// Блокирующий вызов — запускать в горутине из main. Период берётся из аргумента.
func RunExpirationReminderWorker(ctx context.Context, svc *Service, interval time.Duration) {
	if interval <= 0 {
		interval = 1 * time.Hour
	}

	// первый прогон с небольшой задержкой, чтобы дать сервису подняться
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("user-subscription reminder worker stopped")
			return
		case <-timer.C:
			if err := svc.processExpirationReminders(ctx); err != nil {
				slog.Error("user-subscription reminder run failed", "err", err)
			}
			timer.Reset(interval)
		}
	}
}

// processExpirationReminders обрабатывает один проход воркера.
func (s *Service) processExpirationReminders(ctx context.Context) error {
	candidates, err := s.repo.FindReminderCandidates(ctx)
	if err != nil {
		return fmt.Errorf("find reminder candidates: %w", err)
	}

	var sent int
	for _, c := range candidates {
		if decideReminderStage(c, time.Now().UTC()) == stageNone {
			continue
		}
		done, err := s.sendReminder(ctx, c.TelegramID)
		if err != nil {
			slog.Error("user-subscription send reminder failed", "telegram_id", c.TelegramID, "err", err)
			continue
		}
		if done {
			sent++
		}
	}

	if sent > 0 {
		slog.Info("user-subscription reminders sent", "count", sent)
	}
	return nil
}

// decideReminderStage решает, какую веху нужно отправить для кандидата сейчас,
// учитывая статус (trial/active), сколько осталось до конца и что уже отправлено.
// Возвращает stageNone, если отправлять нечего.
func decideReminderStage(c reminderCandidate, now time.Time) reminderStage {
	// если истёкший anchor не совпадает с текущим expires_at — значит подписку
	// продлили, прошлые вехи неактуальны (их сбросит репозиторий при записи).
	lastStage := reminderStage(c.LastReminderStage)
	if c.ReminderAnchorSet && !c.ReminderAnchorAt.Equal(c.ExpiresAt) {
		lastStage = stageNone
	}

	// сколько целых дней до окончания (может быть отрицательным, если уже прошло)
	remaining := c.ExpiresAt.Sub(now)

	isTrial := c.Status == string(StatusTrial)

	// Уже истекла?
	if !c.ExpiresAt.After(now) {
		if lastStage == stageExpired {
			return stageNone // уже уведомляли об окончании
		}
		return stageExpired
	}

	// Ещё активна — считаем дни до конца (округляем вверх: <24ч = «1 день»).
	days := int(remaining.Hours() / 24)
	if remaining%(24*time.Hour) > 0 {
		days++
	}

	if isTrial {
		// Для триала — только за 1 день. Стадии d7/d3 пропускаем.
		if days <= 1 && !stageAlreadySent(lastStage, stageD1) {
			return stageD1
		}
		return stageNone
	}

	// Платная подписка: 7 / 3 / 1 день.
	switch {
	case days <= 1 && !stageAlreadySent(lastStage, stageD1):
		return stageD1
	case days <= 3 && days > 1 && !stageAlreadySent(lastStage, stageD3):
		return stageD3
	case days <= 7 && days > 3 && !stageAlreadySent(lastStage, stageD7):
		return stageD7
	}
	return stageNone
}

// stageAlreadySent сообщает, была ли уже отправлена веха target (или более поздняя).
// Порядок вех по «свежести»: d7 < d3 < d1 < expired.
func stageAlreadySent(last, target reminderStage) bool {
	return stageRank(last) >= stageRank(target)
}

func stageRank(s reminderStage) int {
	switch s {
	case stageD7:
		return 1
	case stageD3:
		return 2
	case stageD1:
		return 3
	case stageExpired:
		return 4
	default:
		return 0
	}
}

// sendReminder отправляет положенную веху. Кандидат перечитывается под
// блокировкой строки: пока воркер идёт по списку, человек мог продлить подписку
// или sweep-воркер — закрыть её и уже написать об окончании. false — слать
// нечего.
func (s *Service) sendReminder(ctx context.Context, telegramID int64) (bool, error) {
	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	c, err := s.repo.LockReminderCandidateTx(ctx, tx, telegramID)
	if err != nil || c == nil {
		return false, err
	}
	stage := decideReminderStage(*c, time.Now().UTC())
	if stage == stageNone {
		return false, nil
	}
	if err := s.sendReminderTx(ctx, tx, *c, stage); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// sendReminderTx формирует текст, публикует уведомление (через outbox) и
// фиксирует отправленную веху (dedup) — в переданной транзакции.
func (s *Service) sendReminderTx(ctx context.Context, tx pgx.Tx, c reminderCandidate, stage reminderStage) error {
	if err := s.notifyTx(ctx, tx, kafkacontracts.TgNotification{
		TelegramID: c.TelegramID,
		Message:    reminderText(c.Status == string(StatusTrial), stage, c.ExpiresAt),
		ParseMode:  "Markdown",
		Keyboard:   kafkacontracts.TgKeyboardTrialOrBuy, // содержит «Купить подписку»
	}); err != nil {
		return err
	}
	return s.repo.MarkReminderSentTx(ctx, tx, c.TelegramID, string(stage), c.ExpiresAt)
}

// reminderText формирует текст напоминания.
func reminderText(isTrial bool, stage reminderStage, expiresAt time.Time) string {
	if isTrial {
		switch stage {
		case stageExpired:
			return "⌛ Твой *пробный период* закончился.\n\n" +
				"Чтобы продолжить пользоваться сервисом, оформи подписку 👇"
		default: // stageD1
			return "⏳ Твой *пробный период* заканчивается завтра.\n\n" +
				"Чтобы не потерять доступ, оформи подписку 👇"
		}
	}

	// Платная подписка.
	switch stage {
	case stageExpired:
		return "⌛ Твоя подписка закончилась.\n\n" +
			"Продли её, чтобы снова пользоваться сервисом 👇"
	case stageD1:
		return "⏳ Твоя подписка заканчивается *завтра*.\n\n" +
			"Продли её заранее, чтобы не потерять доступ 👇"
	case stageD3:
		return "⏳ Твоя подписка заканчивается через *3 дня*.\n\n" +
			"Можно продлить уже сейчас 👇"
	case stageD7:
		return "⏳ Твоя подписка заканчивается через *7 дней*.\n\n" +
			"Можно продлить заранее 👇"
	default:
		return "⏳ Не забудь продлить подписку 👇"
	}
}

// ----------------------------------------------------------------------------
// Методы репозитория для воркера напоминаний.
// (Размещены здесь же, чтобы доработка была в одном файле; используют тот же
// тип Repository.)
// ----------------------------------------------------------------------------

// FindReminderCandidates выбирает активные подписки с заданным сроком окончания.
// Берём только status IN ('trial','active') и непустой expires_at.
func (r *Repository) FindReminderCandidates(ctx context.Context) ([]reminderCandidate, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	rows, err := r.pool.Query(queryCtx, `
		SELECT telegram_id, status, expires_at, last_reminder_stage, reminder_anchor_at
		FROM user_subscriptions
		WHERE status IN ('trial', 'active')
		  AND expires_at IS NOT NULL
		  AND expires_at <= now() + interval '8 days'
		  AND (
		        last_reminder_stage IS DISTINCT FROM 'expired'
		        OR reminder_anchor_at IS DISTINCT FROM expires_at
		      )
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []reminderCandidate
	for rows.Next() {
		c, err := scanReminderCandidate(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *c)
	}
	return out, rows.Err()
}

// LockReminderCandidateTx читает состояние напоминаний одной подписки под
// блокировкой строки. nil — подписка не пробная и не действующая (закрыта,
// в льготном периоде) либо без срока: напоминать не о чем.
func (r *Repository) LockReminderCandidateTx(ctx context.Context, tx pgx.Tx, telegramID int64) (*reminderCandidate, error) {
	c, err := scanReminderCandidate(tx.QueryRow(ctx, `
		SELECT telegram_id, status, expires_at, last_reminder_stage, reminder_anchor_at
		FROM user_subscriptions
		WHERE telegram_id = $1
		  AND status IN ('trial', 'active')
		  AND expires_at IS NOT NULL
		FOR UPDATE
	`, telegramID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock reminder candidate: %w", err)
	}
	return c, nil
}

func scanReminderCandidate(row pgx.Row) (*reminderCandidate, error) {
	var (
		c         reminderCandidate
		lastStage *string
		anchorAt  *time.Time
	)
	if err := row.Scan(&c.TelegramID, &c.Status, &c.ExpiresAt, &lastStage, &anchorAt); err != nil {
		return nil, err
	}
	if lastStage != nil {
		c.LastReminderStage = *lastStage
	}
	if anchorAt != nil {
		c.ReminderAnchorSet = true
		c.ReminderAnchorAt = anchorAt.UTC()
	}
	c.ExpiresAt = c.ExpiresAt.UTC()
	return &c, nil
}

// MarkReminderSentTx фиксирует отправленную веху и привязывает её к текущему
// expires_at (anchor). Если expires_at позже изменится (продление), несовпадение
// anchor'а заставит воркер начать цикл заново.
func (r *Repository) MarkReminderSentTx(ctx context.Context, tx pgx.Tx, telegramID int64, stage string, expiresAt time.Time) error {
	_, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET last_reminder_stage = $2,
		    reminder_anchor_at = $3,
		    updated_at = now()
		WHERE telegram_id = $1
	`, telegramID, stage, expiresAt)
	return err
}
