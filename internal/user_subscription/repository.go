package user_subscription

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"vpn-platform/internal/accounts"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/nudges"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func computeDaysLeft(expiresAt *time.Time) int {
	if expiresAt == nil {
		return 0
	}
	now := time.Now().UTC()
	if !expiresAt.After(now) {
		return 0
	}
	return int(expiresAt.Sub(now).Hours()/24) + 1
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

// ensureUserAndStateTx возвращает аккаунт, которому принадлежат права, и
// заводит для него строку подписки. Все дальнейшие запросы транзакции обязаны
// использовать возвращённый номер: команда могла прийти на Telegram ID, который
// уже привязан к аккаунту с сайта, или на поглощённую запись.
func (r *Repository) ensureUserAndStateTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string) (int64, error) {
	if country == "" {
		country = "LT"
	}

	accountID, err := accounts.EnsureTx(ctx, tx, telegramID)
	if err != nil {
		return 0, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO user_subscriptions (
			telegram_id, status, country_code, trial_used,
			auto_renew_enabled, cancel_at_period_end, access_rev
		)
		VALUES ($1, $2, $3, false, false, false, 0)
		ON CONFLICT (telegram_id) DO NOTHING
	`, accountID, string(StatusNone), country); err != nil {
		return 0, fmt.Errorf("insert subscription state: %w", err)
	}

	return accountID, nil
}

func (r *Repository) scanState(row pgx.Row) (*SubscriptionState, error) {
	var s SubscriptionState
	var currentPlan sql.NullString
	var startedAt sql.NullTime
	var expiresAt sql.NullTime
	var graceUntil sql.NullTime
	var canceledAt sql.NullTime
	var lastPaymentID sql.NullString
	var country sql.NullString

	err := row.Scan(
		&s.TelegramID,
		&s.Status,
		&currentPlan,
		&s.TrialUsed,
		&startedAt,
		&expiresAt,
		&graceUntil,
		&canceledAt,
		&lastPaymentID,
		&country,
		&s.AutoRenewEnabled,
		&s.CancelAtPeriodEnd,
		&s.AccessRev,
	)
	if err != nil {
		return nil, err
	}

	if currentPlan.Valid {
		s.CurrentPlanCode = currentPlan.String
	}
	if startedAt.Valid {
		t := startedAt.Time.UTC()
		s.StartedAt = &t
	}
	if expiresAt.Valid {
		t := expiresAt.Time.UTC()
		s.ExpiresAt = &t
	}
	if graceUntil.Valid {
		t := graceUntil.Time.UTC()
		s.GraceUntil = &t
	}
	if canceledAt.Valid {
		t := canceledAt.Time.UTC()
		s.CanceledAt = &t
	}
	if lastPaymentID.Valid {
		s.LastPaymentID = lastPaymentID.String
	}
	if country.Valid {
		s.CountryCode = country.String
	}

	if s.Status == StatusGrace && s.GraceUntil != nil {
		s.DaysLeft = computeDaysLeft(s.GraceUntil)
	} else {
		s.DaysLeft = computeDaysLeft(s.ExpiresAt)
	}

	return &s, nil
}

// getStateForUpdateTx читает состояние подписки под блокировкой строки.
//
// Закончившийся период отдаётся как expired, но в базу это НЕ записывается:
// закрывает подписку только тот, кто публикует событие для оркестратора, —
// sweep-воркер или биллинг. Раньше закрытие записывалось прямо здесь, без
// события: стоило человеку нажать кнопку в боте сразу после окончания, как
// подписка закрывалась молча, sweep её больше не видел, а ключ на узлах
// продолжал работать.
func (r *Repository) getStateForUpdateTx(ctx context.Context, tx pgx.Tx, telegramID int64) (*SubscriptionState, error) {
	row := tx.QueryRow(ctx, `
		SELECT
			telegram_id,
			status,
			current_plan_code,
			trial_used,
			started_at,
			expires_at,
			grace_until,
			canceled_at,
			last_payment_id,
			country_code,
			auto_renew_enabled,
			cancel_at_period_end,
			access_rev
		FROM user_subscriptions
		WHERE telegram_id = $1
		FOR UPDATE
	`, telegramID)

	s, err := r.scanState(row)
	if err != nil {
		return nil, fmt.Errorf("select subscription state: %w", err)
	}
	presentLapsedAsExpired(s, time.Now().UTC())
	return s, nil
}

// presentLapsedAsExpired показывает закончившийся период как expired: и тексты
// бота, и правила выдачи обязаны видеть, что доступа уже нет, даже если
// sweep-воркер ещё не дошёл до этой строки.
func presentLapsedAsExpired(s *SubscriptionState, now time.Time) {
	lapsed := false
	switch s.Status {
	case StatusTrial, StatusActive:
		lapsed = s.ExpiresAt != nil && !s.ExpiresAt.After(now)
	case StatusGrace:
		lapsed = s.GraceUntil != nil && !s.GraceUntil.After(now)
	}
	if !lapsed {
		return
	}
	s.Status = StatusExpired
	s.AutoRenewEnabled = false
	s.CancelAtPeriodEnd = true
	s.DaysLeft = 0
}

// closeLapsedPeriodTx закрывает в базе закончившийся период перед выдачей
// нового. Вызывается только непосредственно перед продлением, в транзакции,
// которая опубликует событие активации: узлам отзыв не нужен, а новый период
// не должен унаследовать настройки прошлого (автопродление, статус «пробный»).
func (r *Repository) closeLapsedPeriodTx(ctx context.Context, tx pgx.Tx, telegramID int64) error {
	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET status = 'expired',
			auto_renew_enabled = false,
			cancel_at_period_end = true,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
		  AND (
		        (status IN ('trial', 'active') AND expires_at <= now())
		     OR (status = 'grace' AND grace_until <= now())
		      )
	`, telegramID); err != nil {
		return fmt.Errorf("close lapsed period tx: %w", err)
	}
	return nil
}

func (r *Repository) ensureTokenTx(ctx context.Context, tx pgx.Tx, telegramID int64, expiresAt *time.Time) (string, error) {
	newToken := uuid.NewString()

	if _, err := tx.Exec(ctx, `
		INSERT INTO subscription_tokens (telegram_id, token, expires_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (telegram_id) DO NOTHING
	`, telegramID, newToken, expiresAt); err != nil {
		return "", fmt.Errorf("insert token: %w", err)
	}

	row := tx.QueryRow(ctx, `
		SELECT token
		FROM subscription_tokens
		WHERE telegram_id = $1
		FOR UPDATE
	`, telegramID)

	var token string
	if err := row.Scan(&token); err != nil {
		return "", fmt.Errorf("select token: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE subscription_tokens
		SET expires_at = $2,
			last_issued_at = now(),
			updated_at = now()
		WHERE telegram_id = $1
	`, telegramID, expiresAt); err != nil {
		return "", fmt.Errorf("update token: %w", err)
	}

	return token, nil
}

// Tx-варианты для совмещения с outbox.AddTx в одной транзакции.

func (r *Repository) BeginTx(ctx context.Context) (pgx.Tx, error) {
	return r.pool.Begin(ctx)
}

// StartTrialTx выдаёт пробный период. Ключевые инварианты:
//
//  1. Триал выдаётся РОВНО ОДИН РАЗ за всё время. Защита двухуровневая: флаг
//     trial_used под FOR UPDATE (сериализует параллельные запросы на строке) и
//     UNIQUE (telegram_id, source, business_key) в subscription_grants —
//     инвариант держит БД, а не последовательность if-ов в Go.
//
//  2. Дни триала СКЛАДЫВАЮТСЯ с оплаченным сроком, а не заменяют его. База
//     отсчёта — GREATEST(текущий expires_at, now), поэтому эффективный срок
//     никогда не уменьшается: ни при позднем событии, ни при повторе, ни при
//     выдаче триала поверх действующей подписки.
//
//  3. Платная подписка не понижается до триала. Если у пользователя активная
//     оплата, статус и current_plan_code остаются платными, а триал только
//     добавляет дни: иначе автопродление и отчётность увидели бы «триал» там,
//     где на самом деле оплата.
//
// Льготный период (grace) — сознательное исключение: это состояние принадлежит
// платёжному контуру (ретраи + grace_until), и вмешательство в него из триала
// смешало бы два владельца одного жизненного цикла. Триал остаётся невыданным
// и доступным позже — он не «сгорает».
func (r *Repository) StartTrialTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string, trialDays int) (TrialGrantResult, error) {
	if trialDays <= 0 {
		return TrialGrantResult{}, fmt.Errorf("start trial tx: non-positive trial days %d", trialDays)
	}
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return TrialGrantResult{}, err
	}

	s, err := r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return TrialGrantResult{}, err
	}

	res := TrialGrantResult{State: s, TrialDays: trialDays}

	if s.TrialUsed {
		res.Outcome = TrialAlreadyUsed
		res.PaidActiveBefore = s.Status == StatusActive
		return res, nil
	}
	// Триал один на человека: другой аккаунт с тем же почтовым ящиком или
	// Telegram мог его уже получить.
	acc, err := accounts.GetTx(ctx, tx, telegramID)
	if err != nil {
		return TrialGrantResult{}, err
	}
	claimed, err := accounts.TrialClaimedByOther(ctx, tx, acc)
	if err != nil {
		return TrialGrantResult{}, err
	}
	if claimed {
		res.Outcome = TrialAlreadyUsed
		res.PaidActiveBefore = s.Status == StatusActive
		return res, nil
	}
	if s.Status == StatusGrace {
		res.Outcome = TrialDeferredGrace
		res.PaidActiveBefore = true
		return res, nil
	}

	now := time.Now().UTC()

	// Единственная авторитетная точка отсчёта — БД: GREATEST внутри SQL, а не
	// вычисление в Go по прочитанному ранее значению. Так между чтением и
	// записью не может вклиниться конкурирующее продление.
	paidActive := s.Status == StatusActive && s.ExpiresAt != nil && s.ExpiresAt.After(now)
	res.PaidActiveBefore = paidActive

	newStatus := string(StatusTrial)
	if paidActive {
		newStatus = string(StatusActive)
	}

	var newExpiresAt time.Time
	if err := tx.QueryRow(ctx, `
		UPDATE user_subscriptions
		SET status = $2,
			-- Платный план не затирается триалом: подменять его значило бы
			-- потерять сведения о том, что именно оплатил пользователь.
			current_plan_code = CASE WHEN $6 THEN current_plan_code ELSE $3 END,
			trial_used = true,
			started_at = COALESCE(started_at, $4),
			expires_at = GREATEST(COALESCE(expires_at, $4), $4) + make_interval(days => $5),
			grace_until = NULL,
			canceled_at = CASE WHEN $6 THEN canceled_at ELSE NULL END,
			last_payment_id = CASE WHEN $6 THEN last_payment_id ELSE NULL END,
			auto_renew_enabled = CASE WHEN $6 THEN auto_renew_enabled ELSE false END,
			cancel_at_period_end = CASE WHEN $6 THEN cancel_at_period_end ELSE false END,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
		RETURNING expires_at
	`, telegramID, newStatus, TrialPlanCode, now, trialDays, paidActive).Scan(&newExpiresAt); err != nil {
		return TrialGrantResult{}, fmt.Errorf("update trial subscription tx: %w", err)
	}

	// Запись в журнал — часть ТОЙ ЖЕ транзакции. UNIQUE не даст создать вторую
	// запись даже при гонке; конфликт означает, что триал уже выдан, и весь
	// апдейт откатывается вместе с транзакцией.
	var grantID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO subscription_grants (
			telegram_id, source, business_key, duration_days,
			effective_from, effective_until, granted_at
		)
		VALUES ($1, 'trial', 'trial', $2, $3, $4, $3)
		ON CONFLICT (telegram_id, source, business_key) DO NOTHING
		RETURNING id
	`, telegramID, trialDays, now, newExpiresAt.UTC()).Scan(&grantID)
	if errors.Is(err, pgx.ErrNoRows) {
		// Журнал уже содержит триал, а флаг в подписке его не показывал —
		// значит строка подписки была пересоздана. Начисление отменяем.
		return TrialGrantResult{}, fmt.Errorf("trial grant already recorded for tg=%d: refusing to grant twice", telegramID)
	}
	if err != nil {
		return TrialGrantResult{}, fmt.Errorf("record trial grant tx: %w", err)
	}
	if err := r.claimTrialTx(ctx, tx, acc); err != nil {
		return TrialGrantResult{}, err
	}
	if err := nudges.ScheduleFirstAccessTx(ctx, tx, telegramID, "trial", now); err != nil {
		return TrialGrantResult{}, err
	}
	if err := nudges.ScheduleTrialTx(ctx, tx, telegramID, grantID, now); err != nil {
		return TrialGrantResult{}, err
	}

	if paidActive {
		if err := devices.FollowTx(ctx, tx, telegramID, *s.ExpiresAt, newExpiresAt); err != nil {
			return TrialGrantResult{}, err
		}
	}
	if _, err := r.ensureTokenTx(ctx, tx, telegramID, &newExpiresAt); err != nil {
		return TrialGrantResult{}, err
	}

	s, err = r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return TrialGrantResult{}, err
	}
	res.State = s
	if paidActive {
		res.Outcome = TrialGrantedOnTopOfPaid
	} else {
		res.Outcome = TrialGranted
	}
	return res, nil
}

// claimTrialTx закрепляет признаки аккаунта за выданным триалом. Если их
// одновременно закрепил другой аккаунт, выдача откатывается: повтор команды
// увидит его запись и ответит, что триал использован.
func (r *Repository) claimTrialTx(ctx context.Context, tx pgx.Tx, acc *accounts.Account) error {
	claims := acc.TrialClaims()
	tag, err := tx.Exec(ctx, `
		INSERT INTO trial_claims (claim_key, account_id)
		SELECT unnest($1::text[]), $2
		ON CONFLICT (claim_key) DO UPDATE SET account_id = trial_claims.account_id
		WHERE trial_claims.account_id = EXCLUDED.account_id
	`, claims, acc.ID)
	if err != nil {
		return fmt.Errorf("claim trial: %w", err)
	}
	if tag.RowsAffected() != int64(len(claims)) {
		return fmt.Errorf("trial of account %d was claimed concurrently", acc.ID)
	}
	return nil
}

func (r *Repository) ActivatePaidTx(ctx context.Context, tx pgx.Tx, telegramID int64, country, planCode string, durationDays int, paymentID string, autoRenewEnabled bool) (*SubscriptionState, bool, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, false, err
	}

	s, err := r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return nil, false, err
	}

	if paymentID != "" {
		var inserted bool
		err := tx.QueryRow(ctx, `
			INSERT INTO processed_messages (message_id, source, message_type)
			VALUES ($1, 'billing-service', 'billing.payment_succeeded')
			ON CONFLICT (message_id) DO NOTHING
			RETURNING true
		`, "payment:"+paymentID).Scan(&inserted)
		if errors.Is(err, pgx.ErrNoRows) {
			return s, false, nil
		}
		if err != nil {
			return nil, false, fmt.Errorf("dedup payment message tx: %w", err)
		}
	}

	if paymentID != "" && s.LastPaymentID == paymentID {
		return s, false, nil
	}

	if durationDays <= 0 {
		return nil, false, fmt.Errorf("activate paid tx: non-positive duration %d", durationDays)
	}

	now := time.Now().UTC()

	// Журнал начислений — источник инварианта «один платёж = одно начисление».
	// Пишем ДО обновления срока: конфликт по UNIQUE означает, что этот платёж
	// уже учтён, и продлевать второй раз нельзя.
	//
	// Интервал начисления — тот, на который реально продлевается подписка:
	// от GREATEST(expires_at, now) — той же базы, что в UPDATE ниже (строка
	// уже заблокирована getStateForUpdateTx). Раньше в журнал писалось
	// now..now+N дней, и для продления действующей подписки запись не
	// совпадала с фактическим сроком.
	if paymentID != "" {
		tag, gErr := tx.Exec(ctx, `
			INSERT INTO subscription_grants (
				telegram_id, source, business_key, duration_days,
				effective_from, effective_until, granted_at
			)
			SELECT $1::bigint, 'paid', $2::text, $3::int,
			       b.base, b.base + make_interval(days => $3::int), $4::timestamptz
			FROM (
				SELECT GREATEST(COALESCE(expires_at, $4::timestamptz), $4::timestamptz) AS base
				FROM user_subscriptions
				WHERE telegram_id = $1::bigint
			) b
			ON CONFLICT (telegram_id, source, business_key) DO NOTHING
		`, telegramID, paymentID, durationDays, now)
		if gErr != nil {
			return nil, false, fmt.Errorf("record paid grant tx: %w", gErr)
		}
		if tag.RowsAffected() == 0 {
			return s, false, nil
		}
	}

	if err := r.closeLapsedPeriodTx(ctx, tx, telegramID); err != nil {
		return nil, false, err
	}

	// Семантика: успешный платёж может только ВКЛЮЧИТЬ автопродление и сбросить
	// cancel_at_period_end, но не может их выключить. Это нужно, чтобы платёж криптой
	// (где AutoRenewEnabled=false) не выключал YooKassa-автопродление, если пользователь
	// его раньше включил. Явное выключение автопродления идёт через
	// HandleBillingAutoRenewDisabled / HandleBillingPaymentMethodUnbound / HandleCancel.
	// Продление считается в SQL от GREATEST(expires_at, now): база берётся из
	// строки под блокировкой, а не из значения, прочитанного выше. Иначе две
	// одновременно подтверждённые покупки могли бы посчитаться от одной базы,
	// и одна из длительностей потерялась бы (lost update).
	var newExpiresAt time.Time
	if err := tx.QueryRow(ctx, `
		UPDATE user_subscriptions
		SET status = $2,
			current_plan_code = $3,
			started_at = COALESCE(started_at, $4),
			expires_at = GREATEST(COALESCE(expires_at, $4), $4) + make_interval(days => $5),
			grace_until = NULL,
			canceled_at = NULL,
			last_payment_id = $6,
			auto_renew_enabled = auto_renew_enabled OR $7,
			cancel_at_period_end = CASE WHEN $7 THEN false ELSE cancel_at_period_end END,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
		RETURNING expires_at
	`, telegramID, string(StatusActive), planCode, now, durationDays, paymentID, autoRenewEnabled).Scan(&newExpiresAt); err != nil {
		return nil, false, fmt.Errorf("activate paid subscription tx: %w", err)
	}

	if _, err := r.ensureTokenTx(ctx, tx, telegramID, &newExpiresAt); err != nil {
		return nil, false, err
	}
	if err := nudges.ScheduleFirstAccessTx(ctx, tx, telegramID, "paid", now); err != nil {
		return nil, false, err
	}

	s, err = r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return nil, false, err
	}
	return s, true, nil
}

func (r *Repository) CancelTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string) (*SubscriptionState, bool, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, false, err
	}

	s, err := r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return nil, false, err
	}

	if s.Status != StatusTrial && s.Status != StatusActive && s.Status != StatusGrace {
		return s, false, nil
	}

	now := time.Now().UTC()

	if s.Status == StatusTrial {
		if _, err := tx.Exec(ctx, `
			UPDATE user_subscriptions
			SET status = $2,
				expires_at = $3,
				grace_until = NULL,
				canceled_at = $3,
				auto_renew_enabled = false,
				cancel_at_period_end = true,
				access_rev = access_rev + 1,
				updated_at = now()
			WHERE telegram_id = $1
		`, telegramID, string(StatusExpired), now); err != nil {
			return nil, false, fmt.Errorf("cancel trial subscription tx: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE subscription_tokens
			SET expires_at = $2, updated_at = now()
			WHERE telegram_id = $1
		`, telegramID, now); err != nil {
			return nil, false, fmt.Errorf("expire token tx: %w", err)
		}
	} else {
		if _, err := tx.Exec(ctx, `
			UPDATE user_subscriptions
			SET auto_renew_enabled = false,
				cancel_at_period_end = true,
				canceled_at = $2,
				updated_at = now()
			WHERE telegram_id = $1
		`, telegramID, now); err != nil {
			return nil, false, fmt.Errorf("cancel paid auto-renew tx: %w", err)
		}
	}

	s, err = r.getStateForUpdateTx(ctx, tx, telegramID)
	if err != nil {
		return nil, false, err
	}
	return s, true, nil
}

func (r *Repository) MarkAutoRenewDisabledTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string) (*SubscriptionState, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET auto_renew_enabled = false,
			cancel_at_period_end = CASE WHEN status IN ('active', 'grace') THEN true ELSE cancel_at_period_end END,
			updated_at = now()
		WHERE telegram_id = $1
	`, telegramID); err != nil {
		return nil, fmt.Errorf("mark auto-renew disabled tx: %w", err)
	}
	return r.getStateForUpdateTx(ctx, tx, telegramID)
}

// MarkGraceStartedTx открывает льготный период. false — открывать нечего.
//
// Событие о неудачном списании может прийти позже оплаты: пока биллинг повторял
// попытки, человек заплатил сам. Поэтому льготный период возможен, только если
// оплаченный срок действительно вышел: раньше он начинался поверх оплаченного
// месяца, а его окончание этот месяц обрезало.
//
// Истёкшую (expired) подписку тоже не оживляем — иначе неуспешное списание
// выдало бы бесплатный доступ тому, у кого подписка уже закончилась.
func (r *Repository) MarkGraceStartedTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string, graceUntil time.Time, reason string) (*SubscriptionState, bool, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, false, err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET status = $2,
			grace_until = $3,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
		  AND status IN ('active', 'grace')
		  AND (expires_at IS NULL OR expires_at <= now())
	`, telegramID, string(StatusGrace), graceUntil.UTC())
	if err != nil {
		return nil, false, fmt.Errorf("mark grace started tx: %w", err)
	}
	_ = reason
	s, err := r.getStateForUpdateTx(ctx, tx, telegramID)
	return s, tag.RowsAffected() == 1, err
}

// AccessPaidBeyondTx сообщает, что доступ оплачен или продлён дальше момента at,
// и удерживает строку подписки. Событие биллинга «доступ закончился» тогда
// устарело: пока оно шло, человек заплатил.
func (r *Repository) AccessPaidBeyondTx(ctx context.Context, tx pgx.Tx, telegramID int64, at time.Time) (bool, error) {
	var beyond bool
	err := tx.QueryRow(ctx, `
		SELECT status IN ('trial', 'active') AND expires_at IS NOT NULL AND expires_at > GREATEST($2, now())
		FROM user_subscriptions WHERE telegram_id = $1
		FOR UPDATE
	`, telegramID, at.UTC()).Scan(&beyond)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check paid term: %w", err)
	}
	return beyond, nil
}

// ExpiredCandidate — кандидат на принудительное истечение (sweep-воркер).
type ExpiredCandidate struct {
	TelegramID int64
	Status     string
}

// FindExpiredForSweep ищет подписки с истёкшим сроком, которые ещё не переведены
// в expired.
//
// Отсрочки разные, чтобы не сломать автопродление:
//   - plainMargin — для тех, у кого автопродление выключено: биллинг их
//     продлевать не будет, отзываем почти сразу;
//   - renewMargin — для тех, у кого автопродление включено: биллинг владеет
//     ими (ретраи + grace), поэтому здесь только страховочная сетка на случай,
//     если биллинг сломался;
//   - для grace смотрим на grace_until, а не на expires_at.
//
// SKIP LOCKED — чтобы параллельные проходы не конкурировали за одни строки.
func (r *Repository) FindExpiredForSweep(ctx context.Context, plainMargin, renewMargin time.Duration, limit int) ([]ExpiredCandidate, error) {
	if limit <= 0 {
		limit = 200
	}
	queryCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	rows, err := r.pool.Query(queryCtx, `
		SELECT telegram_id, status
		FROM user_subscriptions
		WHERE (
		        status IN ('trial', 'active')
		        AND expires_at IS NOT NULL
		        AND expires_at <= now() - (
		              CASE WHEN auto_renew_enabled THEN $2::interval ELSE $1::interval END
		            )
		      )
		   OR (
		        status = 'grace'
		        AND grace_until IS NOT NULL
		        AND grace_until <= now() - $1::interval
		      )
		ORDER BY expires_at NULLS LAST
		LIMIT $3
		FOR UPDATE SKIP LOCKED
	`, plainMargin.String(), renewMargin.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("find expired for sweep: %w", err)
	}
	defer rows.Close()

	var out []ExpiredCandidate
	for rows.Next() {
		var c ExpiredCandidate
		if err := rows.Scan(&c.TelegramID, &c.Status); err != nil {
			return nil, fmt.Errorf("scan expired candidate: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// LockSweepCandidateTx повторно проверяет кандидата sweep-воркера под
// блокировкой строки — в той же транзакции, которая отзовёт доступ.
//
// FindExpiredForSweep выбирает кандидатов вне транзакции (блокировка снимается
// сразу после запроса), а отзыв выполняется позже, по одному. Если между
// выборкой и отзывом пользователь оплатил подписку, без этой проверки
// MarkSuspendedTx обрезал бы только что оплаченный срок до now() (дефект D5).
// Возвращает текущий статус и признак «всё ещё подлежит отзыву».
func (r *Repository) LockSweepCandidateTx(ctx context.Context, tx pgx.Tx, telegramID int64, plainMargin, renewMargin time.Duration) (string, bool, error) {
	var status string
	err := tx.QueryRow(ctx, `
		SELECT status
		FROM user_subscriptions
		WHERE telegram_id = $1
		  AND (
		        (
		          status IN ('trial', 'active')
		          AND expires_at IS NOT NULL
		          AND expires_at <= now() - (
		                CASE WHEN auto_renew_enabled THEN $3::interval ELSE $2::interval END
		              )
		        )
		     OR (
		          status = 'grace'
		          AND grace_until IS NOT NULL
		          AND grace_until <= now() - $2::interval
		        )
		      )
		FOR UPDATE
	`, telegramID, plainMargin.String(), renewMargin.String()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("lock sweep candidate: %w", err)
	}
	return status, true, nil
}

func (r *Repository) MarkSuspendedTx(ctx context.Context, tx pgx.Tx, telegramID int64, country, reason string) (*SubscriptionState, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if _, err := tx.Exec(ctx, `
		UPDATE user_subscriptions
		SET status = $2,
			expires_at = CASE WHEN expires_at IS NULL OR expires_at > $3 THEN $3 ELSE expires_at END,
			grace_until = NULL,
			auto_renew_enabled = false,
			cancel_at_period_end = true,
			access_rev = access_rev + 1,
			updated_at = now()
		WHERE telegram_id = $1
	`, telegramID, string(StatusExpired), now); err != nil {
		return nil, fmt.Errorf("mark suspended tx: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE subscription_tokens
		SET expires_at = $2, updated_at = now()
		WHERE telegram_id = $1
	`, telegramID, now); err != nil {
		return nil, fmt.Errorf("expire token after suspend tx: %w", err)
	}
	_ = reason
	return r.getStateForUpdateTx(ctx, tx, telegramID)
}

func (r *Repository) GetStatusTx(ctx context.Context, tx pgx.Tx, telegramID int64, country string) (*SubscriptionState, error) {
	telegramID, err := r.ensureUserAndStateTx(ctx, tx, telegramID, country)
	if err != nil {
		return nil, err
	}
	return r.getStateForUpdateTx(ctx, tx, telegramID)
}
