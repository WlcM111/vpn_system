package web_gateway

import (
	"context"
	"errors"
	"fmt"
	"html"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	commonkafka "vpn-platform/internal/common/kafka"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/legal"
	"vpn-platform/internal/referrals"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// accountKey — ключ сообщения Kafka: команды одного аккаунта идут по порядку.
func accountKey(accountID int64) string { return strconv.FormatInt(accountID, 10) }

// accessView — состояние доступа.
type accessView struct {
	// State: none | trial | active | grace | expired.
	State    string     `json:"state"`
	Until    *time.Time `json:"until,omitempty"`
	DaysLeft int        `json:"days_left"`
	PlanCode string     `json:"plan_code,omitempty"`
	// TrialAvailable — можно ли начать пробный период. Окончательно решает
	// user-subscription.
	TrialAvailable bool `json:"trial_available"`
	// Seen — когда узлы последний раз видели трафик или подключение. Пусто —
	// подключений ещё не было.
	Seen *time.Time `json:"seen,omitempty"`
}

func (v *accessView) active() bool {
	return v.State == "trial" || v.State == "active" || v.State == "grace"
}

// loadAccess читает подписку аккаунта.
func (a *App) loadAccess(ctx context.Context, accountID int64) (*accessView, error) {
	var (
		v         accessView
		trialUsed bool
	)
	err := a.pool.QueryRow(ctx, `
		SELECT us.status,
		       CASE WHEN us.status = 'grace' THEN us.grace_until ELSE us.expires_at END,
		       COALESCE(us.current_plan_code, ''), us.trial_used,
		       (SELECT max(GREATEST(t.last_connect_at, t.last_traffic_at))
		        FROM vpn_user_traffic_node t WHERE t.telegram_id = us.telegram_id)
		FROM user_subscriptions us WHERE us.telegram_id = $1
	`, accountID).Scan(&v.State, &v.Until, &v.PlanCode, &trialUsed, &v.Seen)
	if errors.Is(err, pgx.ErrNoRows) {
		return &accessView{State: "none", TrialAvailable: true}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load access: %w", err)
	}
	if v.active() {
		left := time.Duration(0)
		if v.Until != nil {
			left = time.Until(*v.Until)
		}
		if left <= 0 {
			// Срок вышел, а сервис подписки ещё не сменил статус.
			v.State = "expired"
		} else {
			v.DaysLeft = int(math.Ceil(left.Hours() / 24))
		}
	}
	v.TrialAvailable = !trialUsed && !v.active()
	return &v, nil
}

type meView struct {
	SignedIn bool         `json:"signed_in"`
	Account  *accountView `json:"account,omitempty"`
	Access   *accessView  `json:"access,omitempty"`
	// BonusSpent — бонус действующей акции аккаунт уже получил: предлагать его
	// снова нельзя.
	BonusSpent bool `json:"bonus_spent,omitempty"`
}

type accountView struct {
	Email    string        `json:"email,omitempty"`
	Telegram *telegramView `json:"telegram,omitempty"`
	Tips     bool          `json:"tips"`
	// Confirmed — недавно вводил код: привязка не попросит подтверждения.
	Confirmed bool `json:"confirmed"`
}

type telegramView struct {
	Username string `json:"username,omitempty"`
	Name     string `json:"name,omitempty"`
}

func (a *App) handleMe(r *request) (any, error) {
	if r.session == nil {
		return meView{}, nil
	}
	ctx := r.Context()
	acc, err := a.accounts.Get(ctx, r.session.AccountID)
	if err != nil {
		return nil, err
	}
	access, err := a.loadAccess(ctx, acc.ID)
	if err != nil {
		return nil, err
	}
	view := &accountView{Email: acc.Email, Tips: acc.TipsEnabled, Confirmed: r.session.confirmed(time.Now())}
	if acc.HasTelegram() {
		view.Telegram = &telegramView{}
		err := a.pool.QueryRow(ctx, `
			SELECT COALESCE(username, ''), btrim(COALESCE(first_name, '') || ' ' || COALESCE(last_name, ''))
			FROM telegram_users WHERE telegram_id = $1
		`, acc.TelegramID).Scan(&view.Telegram.Username, &view.Telegram.Name)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("load telegram profile: %w", err)
		}
	}
	out := meView{SignedIn: true, Account: view, Access: access}
	if terms := a.promo.Load(); terms != nil {
		if out.BonusSpent, err = terms.Spent(ctx, a.pool, acc.ID); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Команды другим сервисам.
// ---------------------------------------------------------------------------

type commandRef struct {
	ID string `json:"id"`
}

// send записывает команду за аккаунтом и отправляет её. Запись идёт первой:
// ход выполнения показывается только её владельцу.
func (a *App) send(ctx context.Context, accountID int64, kind, topic, id string, cmd any) (any, error) {
	if _, err := a.pool.Exec(ctx, `
		INSERT INTO web_commands (command_id, account_id, kind) VALUES ($1, $2, $3)
	`, id, accountID, kind); err != nil {
		return nil, fmt.Errorf("save command: %w", err)
	}
	if err := a.publisher.PublishJSON(ctx, topic, accountKey(accountID), cmd); err != nil {
		return nil, fmt.Errorf("publish %s command: %w", kind, err)
	}
	return commandRef{ID: id}, nil
}

// Виды команд сайта (web_commands.kind).
const (
	commandTrial          = "trial"
	commandCheckout       = "checkout"
	commandDeviceCheckout = "device_checkout"
	commandRotate         = "rotate"
	commandRedeem         = "redeem"
)

// ownCommand проверяет, что команду отправил этот аккаунт (или поглощённый им).
func (a *App) ownCommand(ctx context.Context, accountID int64, id string) (at time.Time, kind string, err error) {
	err = a.pool.QueryRow(ctx, `
		SELECT created_at, kind FROM web_commands WHERE command_id = $1 AND account_id = ANY($2)
	`, id, a.ownIDs(ctx, accountID)).Scan(&at, &kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return at, "", errNotFound
	}
	return at, kind, err
}

// ownIDs — аккаунт и поглощённые им: их заказы и команды тоже его.
func (a *App) ownIDs(ctx context.Context, accountID int64) []int64 {
	ids := []int64{accountID}
	rows, err := a.pool.Query(ctx, `
		WITH RECURSIVE own(id) AS (
			SELECT $1::bigint
			UNION
			SELECT a.account_id FROM accounts a JOIN own ON a.merged_into = own.id
		)
		SELECT id FROM own WHERE id <> $1`, accountID)
	if err != nil {
		return ids
	}
	merged, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return ids
	}
	return append(ids, merged...)
}

// handleCommand — обработал ли user-subscription команду. Успех и отказ
// различает сам раздел: по состоянию подписки или по списку месяцев.
func (a *App) handleCommand(r *request) (any, error) {
	id := r.PathValue("id")
	at, _, err := a.ownCommand(r.Context(), r.session.AccountID, id)
	if err != nil {
		return nil, err
	}
	done, err := outbox.IsProcessed(r.Context(), a.pool, "user-subscription-service", id)
	if err != nil {
		return nil, err
	}
	return map[string]any{"done": done, "slow": !done && time.Since(at) > 30*time.Second}, nil
}

func (a *App) handleTrial(r *request) (any, error) {
	if err := r.decode(&struct{}{}); err != nil {
		return nil, err
	}
	ctx := r.Context()
	acc, err := a.accounts.Get(ctx, r.session.AccountID)
	if err != nil {
		return nil, err
	}
	if err := a.allowTrial(ctx, r, acc); err != nil {
		return nil, err
	}
	id := uuid.NewString()
	return a.send(ctx, acc.ID, commandTrial, commonkafka.TopicSubscriptionCommands, id, &kafkacontracts.StartTrialCommand{
		Type: kafkacontracts.SubscriptionCommandStartTrial, CommandID: id, TelegramID: acc.ID,
	})
}

func (a *App) handleRotate(r *request) (any, error) {
	if err := r.decode(&struct{}{}); err != nil {
		return nil, err
	}
	ctx, accountID := r.Context(), r.session.AccountID
	if ok, err := a.limits.hit(ctx, limitRotate, accountKey(accountID)); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	access, err := a.loadAccess(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if !access.active() {
		return nil, errNoAccess
	}
	id := uuid.NewString()
	return a.send(ctx, accountID, commandRotate, commonkafka.TopicSubscriptionCommands, id, &kafkacontracts.RotateTokenCommand{
		Type: kafkacontracts.SubscriptionCommandRotateToken, CommandID: id, TelegramID: accountID, Reason: "user_request",
	})
}

func (a *App) handleTips(r *request) (any, error) {
	var in struct {
		Enabled bool `json:"enabled"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return nil, a.accounts.SetTips(r.Context(), r.session.AccountID, in.Enabled)
}

// ---------------------------------------------------------------------------
// Друзья.
// ---------------------------------------------------------------------------

func (a *App) handleFriends(r *request) (any, error) {
	st, err := referrals.Load(r.Context(), a.pool, r.session.AccountID, a.cfg.UsersPerMonth)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"invited":          st.InvitedTotal,
		"available_months": st.AvailableMonths,
		"site_url":         a.cfg.PublicURL + "/?ref=" + st.Code,
		"bot_url":          "https://t.me/" + a.cfg.BotUsername + "?start=ref_" + st.Code,
	}, nil
}

func (a *App) handleRedeem(r *request) (any, error) {
	if err := r.decode(&struct{}{}); err != nil {
		return nil, err
	}
	ctx, accountID := r.Context(), r.session.AccountID
	if ok, err := a.limits.hit(ctx, limitRedeem, accountKey(accountID)); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	id := uuid.NewString()
	return a.send(ctx, accountID, commandRedeem, commonkafka.TopicSubscriptionCommands, id, &kafkacontracts.ReferralRedeemCommand{
		Type: kafkacontracts.SubscriptionCommandReferralRedeem, CommandID: id, TelegramID: accountID,
	})
}

// ---------------------------------------------------------------------------
// Сеансы.
// ---------------------------------------------------------------------------

type sessionView struct {
	ID       int64     `json:"id"`
	Label    string    `json:"label"`
	Created  time.Time `json:"created"`
	LastSeen time.Time `json:"last_seen"`
	Current  bool      `json:"current"`
}

func (a *App) handleSessions(r *request) (any, error) {
	rows, err := a.pool.Query(r.Context(), `
		SELECT id, client_label, created_at, last_seen_at, id = $2 FROM web_sessions
		WHERE account_id = $1 AND revoked_at IS NULL AND expires_at > now() AND last_seen_at > now() - $3::interval
		ORDER BY id = $2 DESC, last_seen_at DESC LIMIT 50
	`, r.session.AccountID, r.session.ID, seconds(sessionIdle))
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (sessionView, error) {
		var s sessionView
		err := row.Scan(&s.ID, &s.Label, &s.Created, &s.LastSeen, &s.Current)
		return s, err
	})
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	return map[string]any{"sessions": list}, nil
}

// handleRevokeSessions завершает один сеанс аккаунта или все, кроме текущего.
func (a *App) handleRevokeSessions(r *request) (any, error) {
	var in struct {
		ID int64 `json:"id"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return nil, a.revokeSessions(r.Context(), r.session.AccountID, in.ID, r.session.ID)
}

// ---------------------------------------------------------------------------
// Документы.
// ---------------------------------------------------------------------------

type legalView struct {
	Key   string `json:"key"`
	Title string `json:"title"`
	// HTML — разметка из текста документа (legalHTML), остальное экранировано.
	HTML string `json:"html"`
}

var sectionRe = regexp.MustCompile(`^\d+\. \S`)

// legalHTML размечает текст документа: абзацы разделены пустой строкой, раздел
// начинается с «1. », пункт списка — с «•». Первый абзац — название, оно на
// странице уже есть.
func legalHTML(text string) string {
	// Тире не остаётся в начале строки: его держит неразрывный пробел.
	text = strings.ReplaceAll(text, " — ", "\u00a0— ")
	var sb strings.Builder
	inList := false
	list := func(open bool) {
		if open != inList {
			sb.WriteString(map[bool]string{true: "<ul>", false: "</ul>"}[open])
			inList = open
		}
	}
	for i, p := range strings.Split(text, "\n\n") {
		p = strings.TrimSpace(p)
		if p == "" || i == 0 {
			continue
		}
		if item, ok := strings.CutPrefix(p, "•"); ok {
			list(true)
			sb.WriteString("<li>" + html.EscapeString(strings.TrimSpace(item)) + "</li>")
			continue
		}
		list(false)
		tag := "p"
		if sectionRe.MatchString(p) && len([]rune(p)) < 120 {
			tag = "h2"
		}
		sb.WriteString("<" + tag + ">" + strings.ReplaceAll(html.EscapeString(p), "\n", "<br>") + "</" + tag + ">")
	}
	list(false)
	return sb.String()
}

func (a *App) handleLegal(r *request) (any, error) {
	for _, d := range legal.Documents {
		if d.Key == r.PathValue("key") {
			return legalView{Key: d.Key, Title: d.Title, HTML: legalHTML(d.Text())}, nil
		}
	}
	return nil, errNotFound
}
