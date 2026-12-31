package web_gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"vpn-platform/internal/clients"
	"vpn-platform/internal/webauth"

	"github.com/jackc/pgx/v5"
	"github.com/skip2/go-qrcode"
)

// ============================================================================
// Подключение. Личная ссылка выдаётся двумя путями: по сессии и по билету из
// кнопки «Подключить» в боте. Оба — POST-запросы, ответ не кешируется, в лог
// и в адрес страницы ссылка не попадает.
// ============================================================================

var errTicket = &apiError{Status: 410, Code: "ticket_expired", Message: "Эта кнопка устарела. Откройте бота и нажмите «Подключиться» ещё раз."}

// linkView — личная ссылка и способ передать её приложению.
type linkView struct {
	Platform clients.Platform `json:"platform"`
	App      string           `json:"app"`
	// ImportURL открывает приложение и передаёт подписку; пусто — вручную.
	ImportURL string `json:"import_url,omitempty"`
	// Others — то же для остальных приложений этого устройства: если выбранное
	// не открылось, человек сразу открывает то, что у него стоит.
	Others          []otherApp `json:"others,omitempty"`
	SubscriptionURL string     `json:"subscription_url"`
	QR              []string   `json:"qr"`
	// HandoffURL открывает эту же страницу на другом устройстве: в адресе
	// билет, а не сама ссылка.
	HandoffURL string     `json:"handoff_url"`
	HandoffQR  []string   `json:"handoff_qr"`
	Until      *time.Time `json:"until,omitempty"`
	Seen       *time.Time `json:"seen,omitempty"`
}

type otherApp struct {
	App       string `json:"app"`
	ImportURL string `json:"import_url"`
}

// choice — для какого устройства и приложения нужна ссылка.
type choice struct {
	platform clients.Platform
	app      clients.App
}

func parseChoice(platform, app string) (choice, bool) {
	p, okPlatform := clients.ParsePlatform(platform)
	c, okApp := clients.Lookup(app)
	return choice{p, c}, okPlatform && okApp
}

func (a *App) personalLink(ctx context.Context, accountID int64, c choice, issuedAt *time.Time) (*linkView, error) {
	access, err := a.loadAccess(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if !access.active() {
		return nil, errNoAccess
	}
	var token string
	var rotatedAt *time.Time
	err = a.pool.QueryRow(ctx, `
		SELECT token, rotated_at FROM subscription_tokens WHERE telegram_id = $1 AND revoked_at IS NULL
	`, accountID).Scan(&token, &rotatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errNoAccess
	}
	if err != nil {
		return nil, fmt.Errorf("load subscription link: %w", err)
	}
	// Ссылку перевыпустили: билеты, выданные раньше, больше не действуют.
	if issuedAt != nil && rotatedAt != nil && issuedAt.Before(*rotatedAt) {
		return nil, errTicket
	}
	base := a.cfg.SubscriptionBaseURL + token
	handoff, err := a.cfg.Keys.ConnectURL(a.cfg.PublicURL, webauth.Ticket{
		AccountID: accountID, Platform: string(c.platform), Client: c.app.Key, IssuedAt: time.Now().UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("seal connect ticket: %w", err)
	}
	// На другом устройстве приложения может ещё не быть: страница откроется, но
	// запускать его сама не станет (см. TicketConnect).
	handoff += "&other"
	view := &linkView{
		HandoffURL: handoff, HandoffQR: qrRows(handoff),
		Platform: c.platform, App: c.app.Key,
		ImportURL: c.app.ImportURL(c.platform, base), SubscriptionURL: c.app.SubscriptionURL(base),
		QR:    qrRows(c.app.SubscriptionURL(base)),
		Until: access.Until, Seen: access.Seen,
	}
	for _, o := range clients.Offers(c.platform) {
		if app, _ := clients.Lookup(o.App); app.Key != c.app.Key && app.DirectImport(c.platform) {
			view.Others = append(view.Others, otherApp{App: app.Key, ImportURL: app.ImportURL(c.platform, base)})
		}
	}
	return view, nil
}

func (a *App) handleAccessLink(r *request) (any, error) {
	var in struct {
		Platform string `json:"platform"`
		App      string `json:"app"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	c, ok := parseChoice(in.Platform, in.App)
	if !ok {
		return nil, errBadRequest
	}
	return a.personalLink(r.Context(), r.session.AccountID, c, nil)
}

// qrRows строит QR-код строками из нулей и единиц. Код рисует страница: ни
// ссылка, ни картинка с ней не уходят сторонним сервисам.
func qrRows(content string) []string {
	code, err := qrcode.New(content, qrcode.Medium)
	if err != nil {
		slog.Error("web: qr code failed", "err", err) // содержимое не пишем
		return nil
	}
	code.DisableBorder = true
	bitmap := code.Bitmap()
	rows := make([]string, len(bitmap))
	for i, line := range bitmap {
		b := make([]byte, len(line))
		for j, dark := range line {
			b[j] = '0'
			if dark {
				b[j] = '1'
			}
		}
		rows[i] = string(b)
	}
	return rows
}

// openTicket проверяет билет и находит действующий аккаунт.
func (a *App) openTicket(r *request, sealed string) (int64, webauth.Ticket, error) {
	ctx := r.Context()
	if ok, err := a.limits.hit(ctx, limitTicket, r.network()); err != nil {
		return 0, webauth.Ticket{}, err
	} else if !ok {
		return 0, webauth.Ticket{}, errTooMany
	}
	t, err := a.cfg.Keys.Open(sealed, time.Now())
	if err != nil {
		return 0, webauth.Ticket{}, errTicket
	}
	acc, err := a.accounts.Get(ctx, t.AccountID)
	for err == nil && acc.MergedInto != 0 {
		acc, err = a.accounts.Get(ctx, acc.MergedInto)
	}
	if err != nil {
		return 0, webauth.Ticket{}, err
	}
	return acc.ID, t, nil
}

func (a *App) handleOpenTicket(r *request) (any, error) {
	var in struct {
		Ticket string `json:"ticket"`
		// Platform и App — человек выбрал другое уже на странице.
		Platform string `json:"platform"`
		App      string `json:"app"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	accountID, t, err := a.openTicket(r, in.Ticket)
	if err != nil {
		return nil, err
	}
	if in.Platform != "" || in.App != "" {
		c, ok := parseChoice(in.Platform, in.App)
		if !ok {
			return nil, errBadRequest
		}
		return a.personalLink(r.Context(), accountID, c, &t.IssuedAt)
	}
	c, ok := parseChoice(t.Platform, t.Client)
	if !ok {
		return nil, errTicket
	}
	return a.personalLink(r.Context(), accountID, c, &t.IssuedAt)
}

// handleConnectStatus отвечает, видели ли узлы подключение. Нажатие кнопки
// подключением не считается: основание — только трафик или вход на узел.
func (a *App) handleConnectStatus(r *request) (any, error) {
	var in struct {
		Ticket string `json:"ticket"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	var accountID int64
	switch {
	case in.Ticket != "":
		id, _, err := a.openTicket(r, in.Ticket)
		if err != nil {
			return nil, err
		}
		accountID = id
	case r.session != nil:
		accountID = r.session.AccountID
	default:
		return nil, errSignedOut
	}
	access, err := a.loadAccess(r.Context(), accountID)
	if err != nil {
		return nil, err
	}
	device, err := a.recentDevice(r.Context(), accountID)
	if err != nil {
		return nil, err
	}
	// Трафик виден по устройству: иначе новый телефон считался бы подключённым,
	// пока работает старый. Прежний общий ключ устройств не различает.
	seen := access.Seen
	if device != nil {
		seen = device.Traffic
	}
	// now — часы сервера: по ним интерфейс отличает новое подключение от
	// прежнего, даже если часы устройства отстают.
	return map[string]any{"seen": seen, "device": device, "now": time.Now().UTC()}, nil
}
