package devices

import (
	"context"
	"errors"
	"fmt"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Места под устройства.
//
// В тариф входит Included мест. Каждое место сверх них — отдельная строка со
// своей датой, до которой за него заплачено. Поэтому число мест в любой момент
// не хранится, а считается: Included + сколько строк ещё не истекло.
//
//   «Добавить устройство»                — оплата нового места до конца подписки;
//   «Удалить устройство из подписки»     — место не войдёт в следующую оплату, но
//                                          оплаченный срок доживёт;
//   оплата тарифа                        — продлевает места, которые в неё вошли.
//
// За что заплачено, записано в самом заказе (места и дни). Пока счёт ждёт
// оплаты, подписку могли продлить: если продлевать место «до конца подписки»,
// дешёвый старый счёт дал бы лишний год.
//
// Бесплатный месяц за друга продлевает только подписку: иначе одна покупка за
// 89 ₽ оплачивала бы владельцу месяц для полусотни устройств. Пробные дни, бонус
// покупки и бонус владельца — разовые, их места проживают вместе с подпиской.
// ============================================================================

// Querier — пул или транзакция.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Place — место сверх входящих в тариф.
type Place struct {
	ID        int64
	PaidUntil time.Time
	// Renew — место войдёт в следующую оплату тарифа.
	Renew bool
}

// Subscription — срок, на котором живут места.
type Subscription struct {
	Status    string
	ExpiresAt time.Time
}

// Live — есть действующий доступ.
func (s Subscription) Live(now time.Time) bool {
	switch s.Status {
	case "trial", "active", "grace":
		return s.ExpiresAt.After(now)
	}
	return false
}

// LoadSubscription читает статус и срок. В льготный период срок — его конец.
func LoadSubscription(ctx context.Context, q Querier, accountID int64) (Subscription, error) {
	var s Subscription
	var until *time.Time
	err := q.QueryRow(ctx, `
		SELECT status, CASE WHEN status = 'grace' THEN grace_until ELSE expires_at END
		FROM user_subscriptions WHERE telegram_id = $1
	`, accountID).Scan(&s.Status, &until)
	if errors.Is(err, pgx.ErrNoRows) {
		return Subscription{Status: "none"}, nil
	}
	if err != nil {
		return s, fmt.Errorf("load subscription term: %w", err)
	}
	if until != nil {
		s.ExpiresAt = until.UTC()
	}
	return s, nil
}

// LoadPlaces возвращает места, которые ещё оплачены или могут войти в следующую
// оплату. Старше — история.
func LoadPlaces(ctx context.Context, q Querier, accountID int64, now time.Time) ([]Place, error) {
	rows, err := q.Query(ctx, `
		SELECT id, paid_until, renew FROM subscription_device_places
		WHERE account_id = $1 AND paid_until > $2
		ORDER BY paid_until, id
	`, accountID, now.Add(-renewWindow))
	if err != nil {
		return nil, fmt.Errorf("load device places: %w", err)
	}
	places, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Place, error) {
		var p Place
		err := row.Scan(&p.ID, &p.PaidUntil, &p.Renew)
		p.PaidUntil = p.PaidUntil.UTC()
		return p, err
	})
	if err != nil {
		return nil, fmt.Errorf("load device places: %w", err)
	}
	return places, nil
}

// limitOf — сколько устройств разрешено в момент now.
func limitOf(places []Place, now time.Time) int {
	n := Included
	for _, p := range places {
		if p.PaidUntil.After(now) {
			n++
		}
	}
	return n
}

// Charge — место в счёте.
type Charge struct {
	PlaceID int64 // 0 — новое
	Days    int
	Minor   int64
}

// Quote — доплата за места.
type Quote struct {
	Charges []Charge
	Minor   int64
	// Until — конец подписки, до которого оплачиваются места (у покупки мест).
	Until time.Time
}

// Empty — платить не за что.
func (q Quote) Empty() bool { return len(q.Charges) == 0 }

// Order — состав заказа для billing и user-subscription; nil — мест в нём нет.
func (q Quote) Order() *kafkacontracts.PlacesOrder {
	if q.Empty() {
		return nil
	}
	o := &kafkacontracts.PlacesOrder{Until: q.Until}
	for _, c := range q.Charges {
		o.Items = append(o.Items, kafkacontracts.PlaceItem{ID: c.PlaceID, Days: c.Days})
	}
	return o
}

func (q *Quote) add(p Pricing, placeID int64, gap time.Duration) {
	c := Charge{PlaceID: placeID, Days: daysCovered(gap), Minor: p.Cost(gap)}
	q.Charges = append(q.Charges, c)
	q.Minor += c.Minor
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// PlanQuote — места, которые войдут в оплату тарифа на planDays дней. Место
// оплачивается с того дня, до которого за него уже заплачено.
func (p Pricing) PlanQuote(sub Subscription, places []Place, planDays int, now time.Time) Quote {
	end := later(sub.ExpiresAt, now).Add(time.Duration(planDays) * day)
	if sub.Status == "grace" {
		// Льготный срок не оплачен: новый период начинается сейчас.
		end = now.Add(time.Duration(planDays) * day)
	}
	var q Quote
	for _, pl := range places {
		if !pl.Renew || !pl.PaidUntil.After(now.Add(-renewWindow)) {
			continue
		}
		if gap := end.Sub(later(pl.PaidUntil, now)); gap >= alignment {
			q.add(p, pl.ID, gap)
		}
	}
	return q
}

// Refusal — почему место сейчас не купить; пусто — можно.
type Refusal string

const (
	// RefusalNoSubscription — подписки нет или она закончилась.
	RefusalNoSubscription Refusal = "no_subscription"
	// RefusalTrial — идёт пробный период: сначала тариф.
	RefusalTrial Refusal = "trial"
	// RefusalGrace — последнее списание не прошло: сначала продление.
	RefusalGrace Refusal = "grace"
	// RefusalMax — куплено наибольшее число мест.
	RefusalMax Refusal = "max"
	// RefusalNothing — продлевать нечего.
	RefusalNothing Refusal = "nothing"
	// RefusalOff — предел выключен (DEVICE_LIMIT_ENABLED=false): платить не за что.
	RefusalOff Refusal = "off"
)

func buyable(sub Subscription, now time.Time) Refusal {
	switch {
	case !sub.Live(now):
		return RefusalNoSubscription
	case sub.Status == "trial":
		return RefusalTrial
	case sub.Status == "grace":
		return RefusalGrace
	}
	return ""
}

// AddQuote — цена ещё одного места до конца подписки. Место, которое недавно
// истекло и должно было продлиться, восстанавливается, а не дублируется: иначе в
// следующую оплату вошли бы оба.
func (p Pricing) AddQuote(sub Subscription, places []Place, now time.Time) (Quote, Refusal) {
	if r := buyable(sub, now); r != "" {
		return Quote{}, r
	}
	if limitOf(places, now) >= Included+maxExtra {
		return Quote{}, RefusalMax
	}
	q := Quote{Until: sub.ExpiresAt}
	var id int64
	for _, pl := range places {
		if pl.Renew && !pl.PaidUntil.After(now) && pl.PaidUntil.After(now.Add(-renewWindow)) {
			id = pl.ID
			break
		}
	}
	q.add(p, id, sub.ExpiresAt.Sub(now))
	return q, ""
}

// ExtendQuote — цена продления действующих мест, которые кончаются раньше
// подписки. Так бывает после бесплатного месяца за друга.
func (p Pricing) ExtendQuote(sub Subscription, places []Place, now time.Time) (Quote, Refusal) {
	if r := buyable(sub, now); r != "" {
		return Quote{}, r
	}
	q := Quote{Until: sub.ExpiresAt}
	for _, pl := range places {
		if gap := sub.ExpiresAt.Sub(pl.PaidUntil); pl.Renew && pl.PaidUntil.After(now) && gap >= alignment {
			q.add(p, pl.ID, gap)
		}
	}
	if q.Empty() {
		return Quote{}, RefusalNothing
	}
	return q, ""
}

// ---------------------------------------------------------------------------
// Изменения. Вызываются в транзакции, где строка подписки уже заблокирована.
// ---------------------------------------------------------------------------

// ApplyPlanTx продлевает места, вошедшие в оплату тарифа. end — новый конец
// подписки.
func ApplyPlanTx(ctx context.Context, tx pgx.Tx, accountID int64, order *kafkacontracts.PlacesOrder, paymentID string, end, now time.Time) error {
	if order == nil || len(order.Items) == 0 {
		return nil
	}
	_, err := applyTx(ctx, tx, accountID, order.Items, paymentID, func(int) time.Time { return end }, now)
	return err
}

// ApplyPlacesTx применяет покупку мест. false — эта оплата уже применена.
func ApplyPlacesTx(ctx context.Context, tx pgx.Tx, accountID int64, order *kafkacontracts.PlacesOrder, paymentID string, now time.Time) (bool, error) {
	if order == nil || len(order.Items) == 0 {
		return false, fmt.Errorf("device places payment %s has no places", paymentID)
	}
	return applyTx(ctx, tx, accountID, order.Items, paymentID, func(days int) time.Time {
		if order.Until.After(now) {
			return order.Until
		}
		// Оплатили, когда подписка уже закончилась: срок отсчитывается от
		// оплаты, место дождётся продления.
		return now.Add(time.Duration(days) * day)
	}, now)
}

func applyTx(ctx context.Context, tx pgx.Tx, accountID int64, items []kafkacontracts.PlaceItem, paymentID string, end func(days int) time.Time, now time.Time) (bool, error) {
	if paymentID == "" {
		return false, errors.New("device places payment without an id")
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO subscription_place_payments (payment_id, account_id, places) VALUES ($1, $2, '{}')
		ON CONFLICT (payment_id) DO NOTHING
	`, paymentID, accountID)
	if err != nil {
		return false, fmt.Errorf("record device places payment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		if item.Days <= 0 {
			return false, fmt.Errorf("device places payment %s: bad term %d", paymentID, item.Days)
		}
		id, err := payPlaceTx(ctx, tx, accountID, item, paymentID, end(item.Days), now)
		if err != nil {
			return false, err
		}
		ids = append(ids, id)
	}
	if _, err := tx.Exec(ctx, `UPDATE subscription_place_payments SET places = $2 WHERE payment_id = $1`, paymentID, ids); err != nil {
		return false, fmt.Errorf("record paid places: %w", err)
	}
	return true, logTx(ctx, tx, accountID, 0, "place_paid", "system", fmt.Sprintf("payment %s, places %v", paymentID, ids))
}

func payPlaceTx(ctx context.Context, tx pgx.Tx, accountID int64, item kafkacontracts.PlaceItem, paymentID string, end, now time.Time) (int64, error) {
	if item.ID != 0 {
		var paidUntil time.Time
		err := tx.QueryRow(ctx, `
			SELECT paid_until FROM subscription_device_places WHERE id = $1 AND account_id = $2 FOR UPDATE
		`, item.ID, accountID).Scan(&paidUntil)
		if err == nil {
			_, err = tx.Exec(ctx, `
				UPDATE subscription_device_places SET paid_until = $2, updated_at = now() WHERE id = $1
			`, item.ID, extended(paidUntil, item.Days, end, now))
			if err != nil {
				return 0, fmt.Errorf("extend device place: %w", err)
			}
			return item.ID, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, fmt.Errorf("lock device place: %w", err)
		}
		// Строки нет — но за место заплачено, и оно должно появиться.
	}
	var id int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO subscription_device_places (account_id, paid_until, created_payment_id)
		VALUES ($1, $2, $3) RETURNING id
	`, accountID, extended(time.Time{}, item.Days, end, now), paymentID).Scan(&id); err != nil {
		return 0, fmt.Errorf("add device place: %w", err)
	}
	return id, nil
}

// extended — до какого дня дойдёт место, если оплачено ещё days суток, но не
// дальше end. Срок никогда не уменьшается.
//
// Место уже оплачено до end — значит, оплатили два счёта за одно и то же.
// Оплаченные дни не пропадают: они прибавляются к его сроку, и следующая оплата
// тарифа будет меньше.
func extended(paidUntil time.Time, days int, end, now time.Time) time.Time {
	full := later(paidUntil, now).Add(time.Duration(days) * day)
	until := full
	if full.After(end) || end.Sub(full) < alignment {
		until = end
	}
	if until.Sub(paidUntil) < alignment {
		return full
	}
	return until
}

// FollowTx переносит места вместе с бесплатным продлением подписки с from на to.
// Двигаются только места, оплаченные до конца прежнего срока.
func FollowTx(ctx context.Context, tx pgx.Tx, accountID int64, from, to time.Time) error {
	if from.IsZero() || !to.After(from) {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE subscription_device_places SET paid_until = $3, updated_at = now()
		WHERE account_id = $1 AND paid_until > now() AND paid_until > $2 AND paid_until < $3
	`, accountID, from.Add(-alignment), to); err != nil {
		return fmt.Errorf("extend device places: %w", err)
	}
	return nil
}

// ErrNoPlace — дополнительных мест, к которым применимо действие, нет.
var ErrNoPlace = errors.New("no such device place")

// DropPlaceTx исключает одно место из следующих оплат. Первым — то, что
// кончается раньше.
func DropPlaceTx(ctx context.Context, tx pgx.Tx, accountID int64, actor string, now time.Time) (*Place, error) {
	return switchPlaceTx(ctx, tx, accountID, false, actor, now)
}

// KeepPlaceTx возвращает исключённое место в следующую оплату.
func KeepPlaceTx(ctx context.Context, tx pgx.Tx, accountID int64, actor string, now time.Time) (*Place, error) {
	return switchPlaceTx(ctx, tx, accountID, true, actor, now)
}

func switchPlaceTx(ctx context.Context, tx pgx.Tx, accountID int64, renew bool, actor string, now time.Time) (*Place, error) {
	accountID, err := lockTx(ctx, tx, accountID)
	if err != nil {
		return nil, err
	}
	// Вернуть можно только место, которое ещё оплачено: истёкшее покупают заново.
	order, since, action := "paid_until, id DESC", now.Add(-renewWindow), "place_removed"
	if renew {
		order, since, action = "paid_until DESC, id", now, "place_kept"
	}
	var p Place
	err = tx.QueryRow(ctx, `
		UPDATE subscription_device_places SET renew = $2, updated_at = now()
		WHERE id = (
			SELECT id FROM subscription_device_places
			WHERE account_id = $1 AND renew <> $2 AND paid_until > $3
			ORDER BY `+order+` LIMIT 1 FOR UPDATE
		)
		RETURNING id, paid_until, renew
	`, accountID, renew, since).Scan(&p.ID, &p.PaidUntil, &p.Renew)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoPlace
	}
	if err != nil {
		return nil, fmt.Errorf("switch device place: %w", err)
	}
	p.PaidUntil = p.PaidUntil.UTC()
	return &p, logTx(ctx, tx, accountID, 0, action, actor, fmt.Sprintf("place %d", p.ID))
}

// logTx записывает действие с устройством или местом.
func logTx(ctx context.Context, tx pgx.Tx, accountID, deviceID int64, action, actor, details string) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO subscription_device_log (account_id, device_id, action, actor, details)
		VALUES ($1, NULLIF($2, 0::bigint), $3, $4, $5)
	`, accountID, deviceID, action, actor, details); err != nil {
		return fmt.Errorf("write device log: %w", err)
	}
	return nil
}
