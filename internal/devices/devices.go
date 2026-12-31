// Package devices — устройства подписки: сколько их разрешено, кто они и какие
// из них сейчас имеют доступ.
//
// Пакет общий, как internal/accounts: устройство появляется при обновлении
// подписки (vpn-orchestrator), отключается из бота и с сайта, а места под него
// оплачивает billing и продлевает user-subscription. Правила при этом одни.
//
// Порядок блокировок во всех изменениях одинаков: аккаунт → строка подписки →
// устройства и места. Строка подписки служит замком: два телефона, пришедшие
// одновременно на последнее место, проверяются по очереди.
package devices

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"vpn-platform/internal/accounts"

	"github.com/jackc/pgx/v5"
)

// Status — состояние устройства.
type Status string

const (
	// StatusActive — занимает место, ключи выданы.
	StatusActive Status = "active"
	// StatusWaiting — места нет. Займёт его само, когда обновит подписку и место
	// найдётся.
	StatusWaiting Status = "waiting"
	// StatusBlocked — отключено владельцем: само не вернётся.
	StatusBlocked Status = "blocked"
	// StatusRetired — прежний общий ключ отслужил.
	StatusRetired Status = "retired"
)

// Причины состояния.
const (
	ReasonLimit     = "limit"      // не хватило места
	ReasonDisplaced = "displaced"  // место закончилось
	ReasonRotated   = "rotated"    // ссылка перевыпущена
	ReasonTrialUsed = "trial_used" // пробный период на устройстве уже был
	ReasonOwner     = "owner"      // отключил владелец
	ReasonDeadline  = "deadline"   // переходный срок общего ключа вышел
)

// Actor — кто изменил состав устройств.
const (
	ActorApp    = "app"
	ActorBot    = "bot"
	ActorSite   = "site"
	ActorSystem = "system"
)

const (
	kindApp    = "app"
	kindShared = "shared"

	// disconnectsPerDay — сколько раз в сутки можно отключить устройства. Без
	// предела пять мест делили бы между собой сколько угодно людей по очереди.
	disconnectsPerDay = 10
	// waitingRows — сколько устройств без места запоминается: номер устройства
	// подделать можно, и поток выдуманных не должен наполнять базу.
	waitingRows = 20
	// noticePause — как часто писать владельцу, что места не хватило.
	noticePause = day
	// seenStep — точность отметки «когда обновляло подписку». По ней страница
	// подключения узнаёт, что приложение только что получило подписку, а чаще
	// писать в базу незачем.
	seenStep = 10 * time.Second
)

// Device — устройство аккаунта.
type Device struct {
	ID         int64
	Kind       string
	Status     Status
	Reason     string
	StatusAt   time.Time
	App        string
	AppVersion string
	OS         string
	OSVersion  string
	Model      string
	// AddedAt — когда заняло место; nil — ещё ни разу.
	AddedAt       *time.Time
	FirstSeenAt   time.Time
	LastSeenAt    time.Time
	LastTrafficAt *time.Time
	hash          string
}

// Shared — это не устройство, а прежний общий ключ.
func (d *Device) Shared() bool { return d.Kind == kindShared }

// Active — у устройства есть доступ.
func (d *Device) Active() bool { return d.Status == StatusActive }

const deviceColumns = `id, kind, status, status_reason, status_at, app, app_version, os, os_version, model,
	added_at, first_seen_at, last_seen_at, last_traffic_at, COALESCE(hwid_hash, '')`

func scanDevice(row pgx.Row) (*Device, error) {
	var d Device
	err := row.Scan(&d.ID, &d.Kind, &d.Status, &d.Reason, &d.StatusAt, &d.App, &d.AppVersion, &d.OS, &d.OSVersion, &d.Model,
		&d.AddedAt, &d.FirstSeenAt, &d.LastSeenAt, &d.LastTrafficAt, &d.hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan device: %w", err)
	}
	return &d, nil
}

var (
	// ErrNotFound — у аккаунта нет такого устройства.
	ErrNotFound = errors.New("device not found")
	// ErrState — действие к устройству в этом состоянии неприменимо.
	ErrState = errors.New("device is in another state")
	// ErrNoFreePlace — свободных мест нет.
	ErrNoFreePlace = errors.New("no free device place")
	// ErrTooOften — предел отключений за сутки.
	ErrTooOften = errors.New("too many disconnects today")
)

// LimitEnabled — действует ли предел. DEVICE_LIMIT_ENABLED=false — аварийный
// рубильник: каждое устройство получает доступ, а приложение без номера —
// прежний общий ключ.
func LimitEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("DEVICE_LIMIT_ENABLED"))) {
	case "false", "0", "no":
		return false
	}
	return true
}

// Verdict — что ответить приложению, которое обновляет подписку.
type Verdict string

const (
	// VerdictActive — доступ есть.
	VerdictActive Verdict = "active"
	// VerdictShared — номера нет, но прежний общий ключ аккаунта ещё работает.
	VerdictShared Verdict = "shared"
	// VerdictLimit — все места заняты.
	VerdictLimit Verdict = "limit"
	// VerdictBlocked — владелец отключил это устройство.
	VerdictBlocked Verdict = "blocked"
	// VerdictNoID — приложение не передало номер устройства.
	VerdictNoID Verdict = "no_id"
	// VerdictTrialUsed — пробный период на этом устройстве уже использован.
	VerdictTrialUsed Verdict = "trial_used"
)

// Admission — решение по запросу подписки.
type Admission struct {
	Verdict Verdict
	// Device — устройство; nil — не распознано или не запоминается.
	Device *Device
	// Added — место занято именно сейчас: ключей на узлах ещё нет.
	Added bool
	// Limit и Active — мест всего и занято.
	Limit, Active int
	// Notify — пора написать владельцу, что места не хватило.
	Notify bool
}

// Find возвращает устройство по номеру. Быстрый путь обновления подписки: без
// блокировок и записи.
func Find(ctx context.Context, q Querier, accountID int64, id Identity) (*Device, error) {
	if !id.Known() {
		return nil, ErrNotFound
	}
	return scanDevice(q.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 AND hwid_hash = $2
	`, accountID, id.Hash))
}

// FindShared возвращает прежний общий ключ аккаунта, если он ещё действует.
func FindShared(ctx context.Context, q Querier, accountID int64, enforce bool, now time.Time) (*Device, error) {
	return scanDevice(q.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices
		WHERE account_id = $1 AND kind = 'shared' AND status = 'active'
		  AND (NOT $2 OR (SELECT shared_until FROM subscription_device_policy WHERE id = 1) > $3)
	`, accountID, enforce, now))
}

// Recent возвращает устройство, которое обновляло подписку последним, если это
// было не раньше since.
func Recent(ctx context.Context, q Querier, accountID int64, since time.Time) (*Device, error) {
	return scanDevice(q.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices
		WHERE account_id = $1 AND kind = 'app' AND last_seen_at > $2
		ORDER BY last_seen_at DESC, id DESC LIMIT 1
	`, accountID, since))
}

// Stale — сведения об устройстве пора обновить: изменились или давно не
// отмечались.
func (d *Device) Stale(id Identity, now time.Time) bool {
	return now.Sub(d.LastSeenAt) >= seenStep ||
		d.App != id.App || d.AppVersion != id.AppVersion || d.OS != id.OS || d.OSVersion != id.OSVersion || d.Model != id.Model
}

// Touch обновляет сведения об устройстве.
func Touch(ctx context.Context, q Querier, deviceID int64, id Identity, now time.Time) error {
	var got int64
	err := q.QueryRow(ctx, `
		UPDATE subscription_devices
		SET last_seen_at = GREATEST(last_seen_at, $2), app = $3, app_version = $4, os = $5, os_version = $6, model = $7
		WHERE id = $1 RETURNING id
	`, deviceID, now, id.App, id.AppVersion, id.OS, id.OSVersion, id.Model).Scan(&got)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("touch device: %w", err)
	}
	return nil
}

// lockTx удерживает аккаунт и его подписку до конца транзакции. Возвращает
// действующий аккаунт: права могли перейти при объединении.
func lockTx(ctx context.Context, tx pgx.Tx, accountID int64) (int64, error) {
	id, err := accounts.EffectiveTx(ctx, tx, accountID)
	if err != nil {
		return 0, err
	}
	var one int
	err = tx.QueryRow(ctx, `SELECT 1 FROM user_subscriptions WHERE telegram_id = $1 FOR UPDATE`, id).Scan(&one)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("lock subscription: %w", err)
	}
	return id, nil
}

// AdmitTx решает, пускать ли устройство, и при наличии места занимает его.
func AdmitTx(ctx context.Context, tx pgx.Tx, accountID int64, id Identity, enforce bool, now time.Time) (Admission, error) {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return Admission{}, err
	}
	places, err := LoadPlaces(ctx, tx, accountID, now)
	if err != nil {
		return Admission{}, err
	}
	a := Admission{Limit: limitOf(places, now)}
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM subscription_devices WHERE account_id = $1 AND kind = 'app' AND status = 'active'
	`, accountID).Scan(&a.Active); err != nil {
		return Admission{}, fmt.Errorf("count devices: %w", err)
	}
	if !id.Known() {
		return admitSharedTx(ctx, tx, accountID, enforce, a, now)
	}

	d, err := scanDevice(tx.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 AND hwid_hash = $2 FOR UPDATE
	`, accountID, id.Hash))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Admission{}, err
	}
	a.Device = d
	if d != nil {
		if err := Touch(ctx, tx, d.ID, id, now); err != nil {
			return Admission{}, err
		}
		switch d.Status {
		case StatusActive:
			a.Verdict = VerdictActive
			return a, nil
		case StatusBlocked:
			a.Verdict = VerdictBlocked
			return a, nil
		}
	}

	reason := ""
	if enforce {
		used, err := trialUsedTx(ctx, tx, accountID, id.Hash)
		switch {
		case err != nil:
			return Admission{}, err
		case used:
			a.Verdict, reason = VerdictTrialUsed, ReasonTrialUsed
		case a.Active >= a.Limit:
			a.Verdict, reason = VerdictLimit, ReasonLimit
		}
	}
	if reason != "" {
		if a.Device, err = waitTx(ctx, tx, accountID, d, id, reason, now); err != nil {
			return Admission{}, err
		}
		if a.Verdict == VerdictLimit {
			a.Notify, err = noticeDueTx(ctx, tx, accountID, "limit_notice", noticePause, now)
		}
		return a, err
	}

	if a.Device, err = activateTx(ctx, tx, accountID, d, id, now); err != nil {
		return Admission{}, err
	}
	a.Verdict, a.Added = VerdictActive, true
	a.Active++
	return a, logTx(ctx, tx, accountID, a.Device.ID, "connected", ActorApp, a.Device.App+" "+a.Device.Model)
}

func activateTx(ctx context.Context, tx pgx.Tx, accountID int64, d *Device, id Identity, now time.Time) (*Device, error) {
	if d != nil {
		return scanDevice(tx.QueryRow(ctx, `
			UPDATE subscription_devices
			SET status = 'active', status_reason = '', status_at = $2, added_at = $2, last_seen_at = GREATEST(last_seen_at, $2)
			WHERE id = $1 RETURNING `+deviceColumns, d.ID, now))
	}
	return scanDevice(tx.QueryRow(ctx, `
		INSERT INTO subscription_devices (
			account_id, hwid_hash, status, status_at, app, app_version, os, os_version, model, added_at, first_seen_at, last_seen_at
		) VALUES ($1, $2, 'active', $3, $4, $5, $6, $7, $8, $3, $3, $3)
		RETURNING `+deviceColumns, accountID, id.Hash, now, id.App, id.AppVersion, id.OS, id.OSVersion, id.Model))
}

// waitTx запоминает устройство, которому не хватило места. nil — таких уже
// слишком много, и это устройство не запоминается: ответ приложению тот же.
func waitTx(ctx context.Context, tx pgx.Tx, accountID int64, d *Device, id Identity, reason string, now time.Time) (*Device, error) {
	if d != nil {
		if d.Reason == reason {
			return d, nil
		}
		return scanDevice(tx.QueryRow(ctx, `
			UPDATE subscription_devices SET status = 'waiting', status_reason = $2, status_at = $3
			WHERE id = $1 RETURNING `+deviceColumns, d.ID, reason, now))
	}
	d, err := scanDevice(tx.QueryRow(ctx, `
		INSERT INTO subscription_devices (
			account_id, hwid_hash, status, status_reason, status_at, app, app_version, os, os_version, model, first_seen_at, last_seen_at
		)
		SELECT $1, $2, 'waiting', $3, $4, $5, $6, $7, $8, $9, $4, $4
		WHERE (SELECT count(*) FROM subscription_devices WHERE account_id = $1 AND status = 'waiting' AND added_at IS NULL) < $10
		RETURNING `+deviceColumns, accountID, id.Hash, reason, now, id.App, id.AppVersion, id.OS, id.OSVersion, id.Model, waitingRows))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	return d, err
}

// admitSharedTx отвечает приложению без номера: до конца переходного срока ему
// выдаётся прежний общий ключ аккаунта, если он был.
func admitSharedTx(ctx context.Context, tx pgx.Tx, accountID int64, enforce bool, a Admission, now time.Time) (Admission, error) {
	if !enforce {
		d, err := EnsureSharedTx(ctx, tx, accountID, now)
		if err != nil {
			return Admission{}, err
		}
		a.Verdict, a.Device = VerdictShared, d
		return a, nil
	}
	policy, err := LoadPolicy(ctx, tx)
	if err != nil {
		return Admission{}, err
	}
	d, err := scanDevice(tx.QueryRow(ctx, `
		SELECT `+deviceColumns+` FROM subscription_devices WHERE account_id = $1 AND kind = 'shared'
	`, accountID))
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return Admission{}, err
	case d.Active() && policy.SharedUntil.After(now):
		a.Verdict, a.Device = VerdictShared, d
		return a, nil
	}
	a.Verdict = VerdictNoID
	return a, nil
}

// EnsureSharedTx заводит прежний общий ключ как устройство особого вида.
func EnsureSharedTx(ctx context.Context, tx pgx.Tx, accountID int64, now time.Time) (*Device, error) {
	return scanDevice(tx.QueryRow(ctx, `
		INSERT INTO subscription_devices (account_id, kind, status, status_at, added_at, first_seen_at, last_seen_at)
		VALUES ($1, 'shared', 'active', $2, $2, $2, $2)
		ON CONFLICT (account_id) WHERE kind = 'shared' DO UPDATE
		SET status = 'active', status_reason = '',
		    status_at = CASE WHEN subscription_devices.status = 'active' THEN subscription_devices.status_at ELSE $2 END
		RETURNING `+deviceColumns, accountID, now))
}

// Policy — сроки перехода на учёт устройств.
type Policy struct {
	StartedAt   time.Time
	SharedUntil time.Time
}

// LoadPolicy читает сроки перехода.
func LoadPolicy(ctx context.Context, q Querier) (Policy, error) {
	var p Policy
	if err := q.QueryRow(ctx, `SELECT started_at, shared_until FROM subscription_device_policy WHERE id = 1`).
		Scan(&p.StartedAt, &p.SharedUntil); err != nil {
		return p, fmt.Errorf("load device policy: %w", err)
	}
	return p, nil
}

// trialUsedTx — идёт пробный период, а это устройство уже получало доступ у
// другого человека или в другом аккаунте. Пробный период — один на устройство:
// иначе его продлевали бы новыми аккаунтами. Объединение аккаунтов этого не
// отменяет: устройство, которое пользовалось первым пробным периодом, не получает
// второй. Периоды, начатые до учёта устройств, доживают как есть.
func trialUsedTx(ctx context.Context, tx pgx.Tx, accountID int64, hash string) (bool, error) {
	var used bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM user_subscriptions s
			CROSS JOIN LATERAL (
				SELECT g.granted_at FROM subscription_grants g
				WHERE g.telegram_id = s.telegram_id AND g.source = 'trial'
				ORDER BY g.effective_until DESC LIMIT 1
			) trial
			JOIN subscription_devices d ON d.hwid_hash = $2 AND d.added_at IS NOT NULL
			JOIN accounts o ON o.account_id = d.account_id
			WHERE s.telegram_id = $1 AND s.status = 'trial'
			  AND trial.granted_at >= (SELECT started_at FROM subscription_device_policy WHERE id = 1)
			  AND (COALESCE(o.merged_into, o.account_id) <> $1 OR EXISTS (
				SELECT 1 FROM subscription_grants e
				WHERE e.telegram_id = $1 AND e.source = 'trial'
				  AND e.granted_at <= d.added_at AND d.added_at < trial.granted_at))
		)
	`, accountID, hash).Scan(&used)
	if err != nil {
		return false, fmt.Errorf("check trial device: %w", err)
	}
	return used, nil
}

// noticeDueTx сообщает, пора ли отправить уведомление, и сразу отмечает его.
func noticeDueTx(ctx context.Context, tx pgx.Tx, accountID int64, action string, pause time.Duration, now time.Time) (bool, error) {
	var recent bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM subscription_device_log WHERE account_id = $1 AND action = $2 AND at > $3)
	`, accountID, action, now.Add(-pause)).Scan(&recent); err != nil {
		return false, fmt.Errorf("check device notice: %w", err)
	}
	if recent {
		return false, nil
	}
	return true, logTx(ctx, tx, accountID, 0, action, ActorSystem, "")
}
