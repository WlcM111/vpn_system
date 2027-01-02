// Package promo — бонус за покупку: дополнительные дни к оплаченному тарифу.
//
// Условия лежат в purchase_bonuses, меняет их владелец (scripts/purchase_bonus.sh).
// Начисляет бонус только user-subscription, в одной транзакции с оплатой. Сайт и
// бот читают те же условия, чтобы показать их до покупки.
package promo

import (
	"context"
	"fmt"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// GrantSource — источник начисления в журнале subscription_grants.
const GrantSource = "promo"

// lateOrder — запас на оформление: человек увидел акцию и нажал «Оплатить», когда
// она уже закончилась или условия поменялись.
const lateOrder = 15 * time.Minute

// moscow — часовой пояс, в котором объявляется срок акции. Смещение задано
// числом: в образах сервисов базы часовых поясов нет.
var moscow = time.FixedZone("MSK", 3*60*60)

// Querier — пул или транзакция.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Promo — условия акции на отрезке времени.
type Promo struct {
	Campaign string
	Title    string
	EndsAt   time.Time
	// OncePerAccount — один бонус на аккаунт за всю акцию.
	OncePerAccount bool

	monthly, quarterly, semiannual, annual int
}

const columns = `campaign, title, ends_at, once_per_account, monthly_days, quarterly_days, semiannual_days, annual_days`

func collect(rows pgx.Rows, err error) ([]*Promo, error) {
	if err != nil {
		return nil, fmt.Errorf("load purchase bonus: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Promo, error) {
		var p Promo
		return &p, row.Scan(&p.Campaign, &p.Title, &p.EndsAt, &p.OncePerAccount,
			&p.monthly, &p.quarterly, &p.semiannual, &p.annual)
	})
	if err != nil {
		return nil, fmt.Errorf("load purchase bonus: %w", err)
	}
	return list, nil
}

// Current возвращает действующую акцию; nil — её сейчас нет.
func Current(ctx context.Context, q Querier) (*Promo, error) {
	list, err := collect(q.Query(ctx, `
		SELECT `+columns+` FROM purchase_bonuses WHERE starts_at <= now() AND now() < ends_at`))
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return list[0], nil
}

// ForPurchase выбирает условия для покупки: те, что действовали при оформлении
// заказа или при оплате, — лучшие для покупателя. Оплата может подтвердиться
// позже, чем закончилась акция, но обещание на странице уже дано. nil — бонуса нет.
func ForPurchase(ctx context.Context, q Querier, plan kafkacontracts.PlanCode, orderedAt, paidAt time.Time) (*Promo, error) {
	if orderedAt.IsZero() {
		orderedAt = paidAt
	}
	list, err := collect(q.Query(ctx, `
		SELECT `+columns+` FROM purchase_bonuses
		WHERE tstzrange(starts_at, ends_at) && tstzrange($1, $2, '[]')
		   OR tstzrange(starts_at, ends_at) @> $3::timestamptz
		ORDER BY starts_at DESC
	`, orderedAt.Add(-lateOrder), orderedAt, paidAt))
	if err != nil {
		return nil, err
	}
	var best *Promo
	for _, p := range list {
		if p.Days(plan) > 0 && (best == nil || p.Days(plan) > best.Days(plan)) {
			best = p
		}
	}
	return best, nil
}

// Days — сколько дней добавляется к тарифу; 0 — тариф не из каталога.
func (p *Promo) Days(plan kafkacontracts.PlanCode) int {
	switch plan {
	case kafkacontracts.PlanCodeMonthly:
		return p.monthly
	case kafkacontracts.PlanCodeQuarterly:
		return p.quarterly
	case kafkacontracts.PlanCodeSemiannual:
		return p.semiannual
	case kafkacontracts.PlanCodeAnnual:
		return p.annual
	}
	return 0
}

// GrantKey — ключ начисления в журнале: повтор с тем же ключом невозможен.
func (p *Promo) GrantKey(paymentID string) string {
	if p.OncePerAccount {
		return p.Campaign
	}
	return p.Campaign + ":" + paymentID
}

// Spent — аккаунт уже получил свой бонус по этой акции.
func (p *Promo) Spent(ctx context.Context, q Querier, accountID int64) (bool, error) {
	if !p.OncePerAccount {
		return false, nil
	}
	var spent bool
	err := q.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM subscription_grants WHERE telegram_id = $1 AND source = $2 AND business_key = $3)
	`, accountID, GrantSource, p.Campaign).Scan(&spent)
	if err != nil {
		return false, fmt.Errorf("check purchase bonus: %w", err)
	}
	return spent, nil
}

// Offer — условия одной фразой: «30 дней в подарок к любому тарифу». Именно к
// тарифу: за место для устройства бонуса нет. Пробелы после предлогов и чисел
// неразрывные: фраза стоит в заголовке баннера.
func (p *Promo) Offer() string {
	low, high := p.monthly, p.monthly
	for _, d := range []int{p.quarterly, p.semiannual, p.annual} {
		low, high = min(low, d), max(high, d)
	}
	if low == high {
		return fmt.Sprintf("%d\u00a0дней в\u00a0подарок к\u00a0любому тарифу", low)
	}
	return fmt.Sprintf("от\u00a0%d до\u00a0%d\u00a0дней в\u00a0подарок к\u00a0тарифу", low, high)
}

// Note — как начисляется бонус.
func (p *Promo) Note() string {
	if p.OncePerAccount {
		return "Дни добавятся сами после оплаты, один раз на аккаунт."
	}
	return "Дни добавятся сами после каждой оплаты."
}

var months = [...]string{"января", "февраля", "марта", "апреля", "мая", "июня",
	"июля", "августа", "сентября", "октября", "ноября", "декабря"}

// Until — до какого момента действует акция: «до 3 января включительно». Если она
// заканчивается не в полночь по Москве, называется и время.
func (p *Promo) Until() string {
	end := p.EndsAt.In(moscow)
	day := func(t time.Time) string { return fmt.Sprintf("%d\u00a0%s", t.Day(), months[t.Month()-1]) }
	if h, m, s := end.Clock(); h+m+s == 0 {
		return "до\u00a0" + day(end.AddDate(0, 0, -1)) + " включительно"
	}
	return "до\u00a0" + day(end) + end.Format(", 15:04") + " по\u00a0Москве"
}
