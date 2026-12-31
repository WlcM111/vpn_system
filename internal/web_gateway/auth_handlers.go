package web_gateway

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"vpn-platform/internal/accounts"
	commonkafka "vpn-platform/internal/common/kafka"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/merge"
	"vpn-platform/internal/referrals"
	"vpn-platform/internal/webauth"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Вход, привязка и подтверждение. Все три операции — один и тот же обмен:
// start → код (почта или бот) → verify. Что именно подтверждается, записано в
// запросе на сервере; браузер этого не выбирает при проверке кода.
// ============================================================================

var (
	errEmail     = &apiError{Status: 400, Code: "invalid_email", Message: "Проверьте адрес почты: он должен выглядеть как name@example.com."}
	errUsername  = &apiError{Status: 400, Code: "invalid_username", Message: "Имя в Telegram начинается с латинской буквы и состоит из букв, цифр и подчёркиваний. Его видно в настройках Telegram."}
	errMail      = &apiError{Status: 502, Code: "mail_failed", Message: "Не получилось отправить письмо. Попробуйте ещё раз через минуту или войдите через Telegram."}
	errMailLimit = &apiError{Status: 429, Code: "mail_limit", Message: "На этот адрес уже отправлено много писем. Подождите час или войдите через Telegram."}
	errGone      = &apiError{Status: 410, Code: "challenge_gone", Message: "Запрос устарел или начат в другом браузере. Начните заново."}
	errWrongCode = &apiError{Status: 400, Code: "wrong_code", Message: "Код не подошёл."}
	errNoTries   = &apiError{Status: 410, Code: "no_attempts", Message: "Попытки закончились. Запросите новый код."}
	errCodeLimit = &apiError{Status: 429, Code: "telegram_limit", Message: "На это имя уже отправлено много кодов. Откройте бота по ссылке: он пришлёт код сразу."}
	errTooSoon   = &apiError{Status: 429, Code: "too_soon", Message: "Новый код можно запросить чуть позже."}
	errReauth    = &apiError{Status: 403, Code: "confirm_required", Message: "Подтвердите, что это вы: пришлём код."}
	errHasEmail  = &apiError{Status: 409, Code: "email_exists", Message: "К аккаунту уже привязана почта."}
	errHasTG     = &apiError{Status: 409, Code: "telegram_exists", Message: "К аккаунту уже привязан Telegram."}
)

// challengeView — состояние запроса для интерфейса. Кода в нём нет.
type challengeView struct {
	ID      string          `json:"id"`
	Kind    webauth.Kind    `json:"kind"`
	Purpose webauth.Purpose `json:"purpose"`
	// Email и Username — то, что ввели в этом браузере.
	Email    string `json:"email,omitempty"`
	Username string `json:"username,omitempty"`
	BotURL   string `json:"bot_url,omitempty"`
	// BotQR — та же ссылка для телефона, если сайт открыт на компьютере.
	BotQR []string `json:"bot_qr,omitempty"`
	// Direct — бота попросили прислать код сразу, ссылка нужна как запасная.
	Direct bool `json:"direct,omitempty"`
	// CodeSent — код уже можно вводить. У запроса с Direct — всегда: нашёл ли
	// бот получателя, сайт не сообщает (иначе форма входа отвечала бы на
	// вопрос, кто пользуется House VPN).
	CodeSent bool `json:"code_sent"`
	// ResendIn и ExpiresIn — секунды: часы пользователя могут отставать.
	ResendIn  int `json:"resend_in"`
	ExpiresIn int `json:"expires_in"`
}

func (a *App) viewChallenge(ch *webauth.Challenge, startArg string) challengeView {
	now := time.Now()
	v := challengeView{
		ID: ch.ID, Kind: ch.Kind, Purpose: ch.Purpose, Email: ch.Email.Address, Username: ch.UsernameHint,
		Direct:    ch.Direct,
		CodeSent:  ch.Direct || ch.Status == "code_sent",
		ResendIn:  int(ch.ResendIn(now).Seconds()),
		ExpiresIn: max(0, int(ch.ExpiresAt.Sub(now).Seconds())),
	}
	if startArg != "" {
		v.BotURL = "https://t.me/" + a.cfg.BotUsername + "?start=" + startArg
		v.BotQR = qrRows(v.BotURL)
	}
	return v
}

func (a *App) startFor(r *request, purpose webauth.Purpose) webauth.Start {
	s := webauth.Start{
		Purpose:     purpose,
		Browser:     ensureToken(r.w, r.Request, cookieBrowser, browserTTL),
		ClientLabel: clientLabel(r.Request),
	}
	if purpose != webauth.PurposeLogin {
		s.AccountID, s.SessionID = r.session.AccountID, r.session.ID
	}
	return s
}

// sendCode отправляет письмо. Для существующего и нового адреса всё одинаково:
// по ответу нельзя узнать, зарегистрирован ли человек.
func (a *App) sendCode(r *request, purpose webauth.Purpose, email accounts.Email) (any, error) {
	if err := a.allowMail(r, email); err != nil {
		return nil, err
	}
	ch, code, err := a.auth.StartEmail(r.Context(), a.startFor(r, purpose), email)
	if err != nil {
		return nil, err
	}
	if err := a.deliverCode(r, ch, code); err != nil {
		return nil, err
	}
	return a.viewChallenge(ch, ""), nil
}

func (a *App) allowMail(r *request, email accounts.Email) error {
	for _, l := range []struct {
		limit   limit
		subject string
		err     *apiError
	}{
		{limitMailPerNetwork, r.network(), errTooMany},
		{limitMailPerAddress, email.Key, errMailLimit},
		{limitMailPerDay, email.Key, errMailLimit},
		{limitMailTotal, "all", errTooMany},
	} {
		ok, err := a.limits.hit(r.Context(), l.limit, l.subject)
		if err != nil {
			return err
		}
		if !ok {
			slog.Warn("web: mail limit reached", "limit", l.limit.name)
			return l.err
		}
	}
	return nil
}

func (a *App) deliverCode(r *request, ch *webauth.Challenge, code string) error {
	l, err := codeLetter(ch.Email, ch.Purpose, code, ch.ClientLabel, a.cfg.PublicURL)
	if err != nil {
		return err
	}
	if err := a.mail.Send(r.Context(), l); err != nil {
		slog.Error("web: send code letter failed", "purpose", ch.Purpose, "err", err)
		// Письмо могло и уйти (ответ потерян), поэтому запрос не отменяется,
		// а повтор разрешён сразу.
		if ferr := a.auth.ForgetSend(context.WithoutCancel(r.Context()), ch.ID); ferr != nil {
			slog.Error("web: forget code send failed", "err", ferr)
		}
		return errMail.with("challenge", a.viewChallenge(ch, ""))
	}
	return nil
}

func (a *App) handleEmailLogin(r *request) (any, error) {
	var in struct {
		Email string `json:"email"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	email, err := accounts.ParseEmail(in.Email)
	if err != nil {
		return nil, errEmail
	}
	return a.sendCode(r, webauth.PurposeLogin, email)
}

func (a *App) handleTelegramLogin(r *request) (any, error) {
	hint, err := typedUsername(r)
	if err != nil {
		return nil, err
	}
	return a.startTelegram(r, webauth.PurposeLogin, hint)
}

// typedUsername — имя в Telegram из запроса. Оно подсказывает боту, кому
// отправить код; какой аккаунт откроется, решает Telegram, подтвердивший код.
// Пусто — имени нет: вместо сообщения человек получит ссылку на бота.
func typedUsername(r *request) (string, error) {
	var in struct {
		Username string `json:"username"`
	}
	if err := r.decode(&in); err != nil {
		return "", err
	}
	if strings.TrimSpace(in.Username) == "" {
		return "", nil
	}
	hint, err := accounts.ParseUsername(in.Username)
	if err != nil {
		return "", errUsername
	}
	return hint, nil
}

// startTelegram начинает подтверждение через Telegram. Код сразу отправляет бот:
// владельцу имени hint, а для повторного подтверждения — в Telegram аккаунта.
// Ссылка на бота есть в ответе всегда: ею пользуются, если имени нет, если
// человек пишет боту впервые или сообщение не пришло.
func (a *App) startTelegram(r *request, purpose webauth.Purpose, hint string) (any, error) {
	if ok, err := a.limits.hit(r.Context(), limitTelegramNetwork, r.network()); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	direct := purpose == webauth.PurposeReauth || hint != ""
	if direct {
		var err error
		if direct, err = a.allowCode(r, purpose, hint); err != nil {
			return nil, err
		}
	}
	ch, arg, err := a.auth.StartTelegram(r.Context(), a.startFor(r, purpose), hint, direct)
	if err != nil {
		return nil, err
	}
	if direct {
		a.askBot(r.Context(), ch.ID)
	}
	return a.viewChallenge(ch, arg), nil
}

// allowCode — можно ли сейчас отправить код по имени. Ответ не зависит от того,
// есть ли у бота такой пользователь.
func (a *App) allowCode(r *request, purpose webauth.Purpose, hint string) (bool, error) {
	subject := nameSubject(hint)
	if purpose == webauth.PurposeReauth {
		subject = accountSubject(r.session.AccountID)
	}
	// Код уже подбирали: владельцу имени остаётся ссылка, на неё порог не влияет.
	if over, err := a.limits.exceeded(r.Context(), limitWrongCodes, subject); err != nil || over {
		return false, err
	}
	for _, l := range []struct {
		limit   limit
		subject string
	}{
		{limitCodesPerNetwork, r.network()},
		{limitCodesPerName, subject},
		{limitCodesPerDay, subject},
		{limitCodesTotal, "all"},
	} {
		ok, err := a.limits.hit(r.Context(), l.limit, l.subject)
		if err != nil {
			return false, err
		}
		if !ok {
			slog.Warn("web: telegram code limit reached", "limit", l.limit.name)
			return false, nil
		}
	}
	return true, nil
}

// askBot просит бота отправить код. В сообщении только номер запроса: код
// выпускает бот, и ни в очереди, ни у сайта его нет. Сбой не прерывает вход:
// ссылка на бота работает и без этого сообщения.
func (a *App) askBot(ctx context.Context, challengeID string) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := a.publisher.PublishJSON(ctx, commonkafka.TopicTgNotifications, challengeID,
		&kafkacontracts.TgNotification{SiteRequest: challengeID}); err != nil {
		slog.Error("web: ask the bot for a code failed", "err", err)
	}
}

// handleReauth начинает повторное подтверждение тем способом, который уже
// привязан. Если их два, выбирает пользователь.
func (a *App) handleReauth(r *request) (any, error) {
	var in struct {
		Kind webauth.Kind `json:"kind"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	acc, err := a.accounts.Get(r.Context(), r.session.AccountID)
	if err != nil {
		return nil, err
	}
	switch {
	case in.Kind == webauth.KindEmail && acc.HasEmail():
		return a.sendCode(r, webauth.PurposeReauth, accounts.Email{Address: acc.Email, Key: acc.EmailKey})
	case in.Kind == webauth.KindTelegram && acc.HasTelegram():
		return a.startTelegram(r, webauth.PurposeReauth, "")
	}
	return nil, errBadRequest
}

func (a *App) handleLinkEmail(r *request) (any, error) {
	var in struct {
		Email string `json:"email"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	email, err := accounts.ParseEmail(in.Email)
	if err != nil {
		return nil, errEmail
	}
	acc, err := a.accounts.Get(r.Context(), r.session.AccountID)
	if err != nil {
		return nil, err
	}
	if acc.HasEmail() {
		return nil, errHasEmail
	}
	if !r.session.confirmed(time.Now()) {
		return nil, errReauth
	}
	return a.sendCode(r, webauth.PurposeLink, email)
}

func (a *App) handleLinkTelegram(r *request) (any, error) {
	hint, err := typedUsername(r)
	if err != nil {
		return nil, err
	}
	acc, err := a.accounts.Get(r.Context(), r.session.AccountID)
	if err != nil {
		return nil, err
	}
	if acc.HasTelegram() {
		return nil, errHasTG
	}
	if !r.session.confirmed(time.Now()) {
		return nil, errReauth
	}
	return a.startTelegram(r, webauth.PurposeLink, hint)
}

// handleChallenge — ожидание перехода в бота. Кто открыл ссылку, не сообщается:
// тот, кто начал вход, мог прислать её другому человеку. Нашёл ли бот владельца
// имени — тоже.
func (a *App) handleChallenge(r *request) (any, error) {
	ch, err := a.auth.Get(r.Context(), r.PathValue("id"), cookieToken(r.Request, cookieBrowser))
	if errors.Is(err, webauth.ErrGone) {
		return nil, errGone
	}
	if err != nil {
		return nil, err
	}
	return a.viewChallenge(ch, ""), nil
}

type challengeRef struct {
	Challenge string `json:"challenge"`
}

func (a *App) handleResend(r *request) (any, error) {
	var in challengeRef
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	browser := cookieToken(r.Request, cookieBrowser)
	cur, err := a.auth.Get(r.Context(), in.Challenge, browser)
	if err == nil && cur.Kind == webauth.KindTelegram {
		return a.resendTelegram(r, cur, browser)
	}
	if err == nil && cur.ResendIn(time.Now()) == 0 {
		err = a.allowMail(r, cur.Email)
	}
	var known *apiError
	if errors.As(err, &known) {
		return nil, known
	}
	if err != nil {
		return nil, challengeError(nil, err)
	}
	ch, code, err := a.auth.ResendEmail(r.Context(), in.Challenge, browser)
	if err != nil {
		return nil, challengeError(ch, err)
	}
	if err := a.deliverCode(r, ch, code); err != nil {
		return nil, err
	}
	return a.viewChallenge(ch, ""), nil
}

// resendTelegram ещё раз просит бота прислать код.
func (a *App) resendTelegram(r *request, cur *webauth.Challenge, browser string) (any, error) {
	if cur.Direct && cur.ResendIn(time.Now()) == 0 {
		if ok, err := a.allowCode(r, cur.Purpose, cur.UsernameHint); err != nil {
			return nil, err
		} else if !ok {
			return nil, errCodeLimit
		}
	}
	ch, err := a.auth.AskAgain(r.Context(), cur.ID, browser)
	if err != nil {
		return nil, challengeError(ch, err)
	}
	a.askBot(r.Context(), ch.ID)
	return a.viewChallenge(ch, ""), nil
}

func (a *App) handleCancelChallenge(r *request) (any, error) {
	var in challengeRef
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	return nil, a.auth.Cancel(r.Context(), in.Challenge, cookieToken(r.Request, cookieBrowser))
}

func challengeError(ch *webauth.Challenge, err error) error {
	switch {
	case errors.Is(err, webauth.ErrGone):
		return errGone
	case errors.Is(err, webauth.ErrTooMany):
		return errNoTries
	case errors.Is(err, webauth.ErrWrongCode):
		return errWrongCode.with("attempts_left", ch.AttemptsLeft())
	case errors.Is(err, webauth.ErrTooSoon):
		if ch != nil {
			return errTooSoon.with("resend_in", int(ch.ResendIn(time.Now()).Seconds())+1)
		}
		return errTooSoon
	}
	return err
}

// verifyResult — итог подтверждения.
type verifyResult struct {
	Purpose webauth.Purpose `json:"purpose"`
	// Created — при входе создан новый аккаунт.
	Created bool `json:"created,omitempty"`
	// Link — итог привязки (accounts.Outcome).
	Link accounts.Outcome `json:"link,omitempty"`
	// ConflictID — номер обращения, если объединить аккаунты нельзя, Reason —
	// почему (accounts.ReasonOtherLogin, merge.RefusedBothPaid, merge.RefusedGrace).
	ConflictID int64  `json:"conflict_id,omitempty"`
	Reason     string `json:"reason,omitempty"`
	// Merge — как сложились права двух аккаунтов.
	Merge *mergeView `json:"merge,omitempty"`
}

type mergeView struct {
	Until *time.Time `json:"until,omitempty"`
	// AddedDays — сколько дней прибавилось, TrialDropped — дни второго пробного
	// периода не прибавились.
	AddedDays    int  `json:"added_days"`
	TrialDropped bool `json:"trial_dropped"`
	// Displaced — устройства, которым не хватило места, Refresh — подписку на
	// части устройств нужно обновить вручную.
	Displaced []string `json:"displaced,omitempty"`
	Refresh   bool     `json:"refresh"`
}

func newMergeView(m *accounts.Merged) *mergeView {
	if m == nil || m.Refusal != "" {
		return nil
	}
	return &mergeView{
		Until: m.Until, AddedDays: m.AddedDays(), TrialDropped: m.TrialDropped >= 24*time.Hour,
		Displaced: m.Displaced, Refresh: m.Refresh,
	}
}

// codeRecipient — кому без его участия уходят коды этого запроса: почте или
// владельцу имени в Telegram. Такие запросы может создавать кто угодно, поэтому
// неверные коды к одному получателю считаются вместе. Пусто — код получил тот,
// кто сам открыл ссылку на бота.
func codeRecipient(ch *webauth.Challenge) string {
	switch {
	case ch.Kind == webauth.KindEmail:
		return ch.Email.Key
	case !ch.ByRequest():
		return ""
	case ch.Purpose == webauth.PurposeReauth:
		return accountSubject(ch.AccountID)
	}
	return nameSubject(ch.UsernameHint)
}

func nameSubject(username string) string { return "@" + strings.ToLower(username) }

func accountSubject(id int64) string { return "account:" + accountKey(id) }

func (a *App) handleVerify(r *request) (any, error) {
	var in struct {
		Challenge string `json:"challenge"`
		Code      string `json:"code"`
		// Ref — код пригласившего из адреса страницы.
		Ref string `json:"ref"`
	}
	if err := r.decode(&in); err != nil {
		return nil, err
	}
	ctx := r.Context()
	if ok, err := a.limits.hit(ctx, limitVerifyNetwork, r.network()); err != nil {
		return nil, err
	} else if !ok {
		return nil, errTooMany
	}
	code, ok := webauth.NormalizeCode(in.Code)
	if !ok {
		return nil, errWrongCode.with("format", true)
	}
	browser := cookieToken(r.Request, cookieBrowser)
	cur, err := a.auth.Get(ctx, in.Challenge, browser)
	if err != nil {
		return nil, challengeError(nil, err)
	}
	recipient := codeRecipient(cur)
	if recipient != "" {
		if over, err := a.limits.exceeded(ctx, limitWrongCodes, recipient); err != nil {
			return nil, err
		} else if over {
			return nil, errTooMany
		}
	}

	var (
		out       verifyResult
		token     string
		accountID int64
		sessionID int64
		device    = ensureToken(r.w, r.Request, cookieDevice, deviceTTL)
	)
	if r.session != nil {
		sessionID = r.session.ID
	}
	ch, err := a.auth.Verify(ctx, in.Challenge, browser, sessionID, code, func(ctx context.Context, tx pgx.Tx, ch *webauth.Challenge) error {
		out = verifyResult{Purpose: ch.Purpose}
		var err error
		switch ch.Purpose {
		case webauth.PurposeLogin:
			accountID, token, out.Created, err = a.loginTx(ctx, tx, r, ch, device)
		case webauth.PurposeReauth:
			accountID = r.session.AccountID
			token, err = rotateSessionTx(ctx, tx, sessionID, accountID)
		case webauth.PurposeLink:
			accountID, token, err = a.linkTx(ctx, tx, r, ch, device, &out)
		}
		return err
	})
	if err != nil {
		if errors.Is(err, webauth.ErrWrongCode) || errors.Is(err, webauth.ErrTooMany) {
			if recipient != "" {
				if _, lerr := a.limits.hit(ctx, limitWrongCodes, recipient); lerr != nil {
					return nil, lerr
				}
			}
		}
		return nil, challengeError(ch, err)
	}
	if token != "" {
		setCookie(r.w, cookieSession, token, sessionTTL)
	}
	setCookie(r.w, cookieBrowser, "", 0)
	slog.Info("web: challenge confirmed", "purpose", ch.Purpose, "kind", ch.Kind, "created", out.Created, "link", out.Link)
	if out.Created {
		a.attributeReferral(ctx, accountID, in.Ref, device)
	}
	if ch.Purpose == webauth.PurposeLogin {
		a.recordSource(ctx, r, accountID, out.Created)
	}
	return out, nil
}

// loginTx входит в аккаунт подтверждённого владельца почты или Telegram.
func (a *App) loginTx(ctx context.Context, tx pgx.Tx, r *request, ch *webauth.Challenge, device string) (accountID int64, token string, created bool, err error) {
	var acc *accounts.Account
	if ch.Kind == webauth.KindEmail {
		acc, created, err = accounts.LoginEmailTx(ctx, tx, ch.Email)
	} else {
		acc, created, err = accounts.LoginTelegramTx(ctx, tx, ch.Telegram)
	}
	if err != nil {
		return 0, "", false, err
	}
	// Прежняя сессия этого браузера закрывается: новая не наследует её токен.
	if r.session != nil {
		if _, err := tx.Exec(ctx, `UPDATE web_sessions SET revoked_at = now() WHERE id = $1`, r.session.ID); err != nil {
			return 0, "", false, err
		}
	}
	if err := a.rememberDeviceTx(ctx, tx, device, acc.ID); err != nil {
		return 0, "", false, err
	}
	token, err = createSessionTx(ctx, tx, acc.ID, clientLabel(r.Request))
	return acc.ID, token, created, err
}

// linkTx привязывает подтверждённый способ входа к аккаунту сессии.
func (a *App) linkTx(ctx context.Context, tx pgx.Tx, r *request, ch *webauth.Challenge, device string, out *verifyResult) (int64, string, error) {
	var res accounts.LinkResult
	var err error
	if ch.Kind == webauth.KindEmail {
		res, err = accounts.LinkEmail(ctx, tx, ch.AccountID, ch.Email, merge.Accounts)
	} else {
		res, err = accounts.LinkTelegram(ctx, tx, ch.AccountID, ch.Telegram, merge.Accounts)
	}
	if err != nil {
		return 0, "", err
	}
	out.Link, out.ConflictID, out.Reason, out.Merge = res.Outcome, res.ConflictID, res.Reason, newMergeView(res.Merge)
	if err := a.rememberDeviceTx(ctx, tx, device, res.AccountID); err != nil {
		return 0, "", err
	}
	token, err := rotateSessionTx(ctx, tx, r.session.ID, res.AccountID)
	return res.AccountID, token, err
}

// attributeReferral засчитывает приглашение новому аккаунту — той же командой,
// что и бот. Своё приглашение с того же устройства не засчитывается.
func (a *App) attributeReferral(ctx context.Context, accountID int64, code, device string) {
	if !referrals.ValidCode(code) {
		return
	}
	var self bool
	if err := a.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM referral_codes c
			JOIN web_devices d ON d.account_id = c.telegram_id
			WHERE c.code = $1 AND d.device_hash = $2)
	`, code, a.cfg.Keys.Digest("device", device)).Scan(&self); err != nil {
		slog.Error("web: check referral device failed", "err", err)
		return
	}
	if self {
		return
	}
	cmd := &kafkacontracts.ReferralAttributeCommand{
		Type:              kafkacontracts.SubscriptionCommandReferralAttribute,
		CommandID:         uuid.NewString(),
		RefereeTelegramID: accountID,
		ReferrerCode:      code,
	}
	if err := a.publisher.PublishJSON(ctx, commonkafka.TopicSubscriptionCommands, accountKey(accountID), cmd); err != nil {
		slog.Error("web: publish referral attribution failed", "err", err)
	}
}

func (a *App) handleLogout(r *request) (any, error) {
	if err := r.decode(&struct{}{}); err != nil {
		return nil, err
	}
	if err := a.revokeSessions(r.Context(), r.session.AccountID, r.session.ID, 0); err != nil {
		return nil, err
	}
	setCookie(r.w, cookieSession, "", 0)
	return nil, nil
}
