package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"time"

	"github.com/google/uuid"

	commonkafka "vpn-platform/internal/common/kafka"
	commonmetrics "vpn-platform/internal/common/metrics"
	"vpn-platform/internal/common/outbox"
	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// ============================================================================
// Сверка узлов (reconcile): желаемое состояние против фактического.
//
// Раньше каждый проход заново отправлял node_sync_user на каждого пользователя
// каждого узла. Узел применял каждую такую команду целиком (удалить и добавить
// учётку в Xray, дважды переписать state.json), очередь команд росла, и отзыв
// доступа или ключ нового пользователя ждали в её хвосте. Теперь проход
// сравнивает и отправляет команду только там, где есть расхождение:
//
//   credentials — учётки нет, она выключена или относится к другому узлу;
//   changed     — профили или ревизия доступа изменились с последней отправки;
//   unconfirmed — команда отправлена, но узел на связи и её не подтвердил;
//   missing     — подтверждённого ключа нет в списке, который прислал узел;
//   node_lost   — узел держит меньше профилей, чем подтвердил (потерял
//                 состояние или инбаунд): его пользователи отправляются заново;
//   refresh     — страховка от расхождений, которых по отчётам узла не видно:
//                 каждая учётка обновляется раз в RefreshInterval, понемногу.
//
// Узлу без связи команды не повторяются: отправленное ждёт его в Kafka, а
// повторы только удлинили бы очередь, которую он будет разбирать.
//
// Обратная сторона — доступ, которого быть не должно. Обычный путь отзыва —
// событие подписки; сверка подбирает то, что событием не закрылось:
//   - включённые учётки людей без действующей подписки;
//   - ключи в списках узлов, которым не соответствует выданный доступ: людей
//     без подписки, людей, которых нет в базе, и ключи на узлах, убранных из
//     vpn_servers (при окончании доступа отозвать их было бы некому).
// ============================================================================

// ReconcileConfig — настройки сверки узлов. Нулевые значения заменяются
// значениями по умолчанию.
type ReconcileConfig struct {
	// Interval — период прохода.
	Interval time.Duration
	// BatchSize — сколько пользователей читать из базы за один запрос.
	BatchSize int
	// RefreshInterval — как часто обновлять учётку, даже если расхождений нет.
	RefreshInterval time.Duration
	// Pace — пауза между пользователями при массовой отправке: команды людям,
	// которые прямо сейчас купили или потеряли доступ, не должны ждать.
	Pace time.Duration
}

const (
	defaultReconcileInterval        = 10 * time.Minute
	defaultReconcileBatchSize       = 200
	defaultReconcileRefreshInterval = 24 * time.Hour
	defaultReconcilePace            = time.Second

	// reconcileUrgentPace — пауза, когда узел потерял пользователей и ключи
	// нужно вернуть как можно скорее.
	reconcileUrgentPace = 50 * time.Millisecond
	// reconcileBurst — столько пользователей за проход отправляются без пауз.
	reconcileBurst = 30
	// reconcileResendAfter — раньше этого срока неподтверждённая команда
	// считается ещё не доехавшей.
	reconcileResendAfter = 5 * time.Minute
	// nodeListMaxAge — список ключей узла старше этого не используется.
	nodeListMaxAge = 5 * time.Minute
	// nodeListLag — на столько подтверждение ключа должно быть старше отчёта
	// узла, чтобы отсутствие ключа в отчёте что-то значило: отчёт собирается
	// несколько секунд, и ключ мог появиться, пока его собирали.
	nodeListLag = 2 * time.Minute
	// closedAccessSettle — сколько ждать обычного отзыва после закрытия
	// подписки, прежде чем отзывать из сверки.
	closedAccessSettle = 10 * time.Minute
	closedAccessBatch  = 500
	// strayConfirmPasses — ключ снимается, если признан лишним столько
	// проходов подряд: правка серверов в базе и отзыв, который ещё в пути, не
	// должны приводить к преждевременному снятию.
	strayConfirmPasses = 2
	// strayUnknownRev — ревизия команды отзыва для человека, которого нет в
	// базе: его настоящая ревизия неизвестна, а команду с ревизией ниже
	// применённой узел игнорирует. Отозванный ключ агент помнит сутки: если за
	// это время человек вернётся, новый ключ на этом узле заработает не раньше.
	strayUnknownRev = int64(1) << 40

	// shortageRetryMin и shortageRetryMax — как часто заново отправлять
	// пользователей узлу, которому это не помогает.
	shortageRetryMin = time.Hour
	shortageRetryMax = 2 * time.Hour
)

// reconcileLockKey — произвольный стабильный ключ advisory-lock для reconcile.
const reconcileLockKey int64 = 776644221100

func (c ReconcileConfig) withDefaults() ReconcileConfig {
	if c.Interval <= 0 {
		c.Interval = defaultReconcileInterval
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultReconcileBatchSize
	}
	if c.RefreshInterval <= 0 {
		c.RefreshInterval = defaultReconcileRefreshInterval
	}
	if c.Pace <= 0 {
		c.Pace = defaultReconcilePace
	}
	return c
}

// RunReconcileWorker периодически сверяет узлы с выданным доступом.
//
// Многоинстансовость: проход защищён advisory-lock в Postgres — если
// оркестратор запущен в нескольких репликах, сверку выполняет только одна за
// раз (остальные тихо пропускают проход).
//
// Блокирующий — вызывать в горутине.
func (s *Service) RunReconcileWorker(ctx context.Context, cfg ReconcileConfig) {
	r := newReconciler(s, cfg)
	// До первого удачного прохода отсчёт идёт от запуска: если сверка не
	// выполнится ни разу, алерт NodeReconcileStalled всё равно сработает.
	commonmetrics.ReconcileLastRun.WithLabelValues().Set(float64(time.Now().Unix()))

	// первый проход — с небольшой задержкой после старта, чтобы не конкурировать
	// с начальной инициализацией консьюмеров.
	select {
	case <-ctx.Done():
		return
	case <-time.After(30 * time.Second):
	}
	r.runOnce(ctx)

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runOnce(ctx)
		}
	}
}

// reconciler — сверка и то, что ей нужно помнить между проходами.
type reconciler struct {
	svc *Service
	cfg ReconcileConfig

	// strays — сколько проходов подряд ключ признан лишним.
	strays map[strayKey]int
	// shortages — узлы, которые держат меньше профилей, чем подтвердили.
	shortages map[string]*nodeShortage
}

func newReconciler(s *Service, cfg ReconcileConfig) *reconciler {
	return &reconciler{
		svc:       s,
		cfg:       cfg.withDefaults(),
		strays:    make(map[strayKey]int),
		shortages: make(map[string]*nodeShortage),
	}
}

func (r *reconciler) runOnce(ctx context.Context) {
	// advisory-lock: одна реплика за раз. pg_try_advisory_lock не блокирует —
	// если лок занят другой репликой, просто пропускаем проход. Лок берётся и
	// снимается на одном соединении (см. Repository.WithAdvisoryLock).
	ran, err := r.svc.repo.WithAdvisoryLock(ctx, reconcileLockKey, r.pass)
	if err != nil {
		slog.Warn("[reconcile] advisory lock check failed", "err", err)
		return
	}
	if !ran {
		slog.Debug("[reconcile] skipped: lock held by another instance")
	}
}

// reconcileResult — итог прохода для журнала и тестов.
type reconcileResult struct {
	// Sent — отправлено команд синхронизации, по причинам.
	Sent map[string]int
	// Closed — людей без подписки, чьи учётки выключены этим проходом.
	Closed int
	// Strays — отозвано лишних ключей.
	Strays int
	// Failed — людей, которых обработать не удалось: следующий проход повторит.
	Failed int
	// Incomplete — один из шагов прохода не выполнился.
	Incomplete bool
}

// pass — один проход; вызывается под advisory-lock.
//
// Отзывы идут первыми: их мало, и они не должны ждать массовой отправки.
func (r *reconciler) pass(ctx context.Context) {
	started := time.Now()
	res := r.reconcile(ctx)
	if ctx.Err() != nil {
		return
	}
	if !res.Incomplete {
		commonmetrics.ReconcileLastRun.WithLabelValues().Set(float64(time.Now().Unix()))
	}

	sent := 0
	for _, n := range res.Sent {
		sent += n
	}
	if sent > 0 || res.Closed > 0 || res.Strays > 0 || res.Failed > 0 {
		slog.Info("[reconcile] pass done",
			"sent", sent, "reasons", fmt.Sprint(res.Sent),
			"closed", res.Closed, "strays", res.Strays, "failed", res.Failed,
			"took", time.Since(started).Round(time.Millisecond).String())
	}
}

func (r *reconciler) reconcile(ctx context.Context) reconcileResult {
	res := reconcileResult{Sent: make(map[string]int)}
	for _, step := range []struct {
		name string
		run  func(context.Context, *reconcileResult) error
	}{
		{"revoke closed accesses", r.revokeClosed},
		{"revoke stray keys", r.revokeStrays},
		{"sync active accesses", r.syncActive},
	} {
		// Прерванный остановкой сервиса проход — не сбой: следующий продолжит с
		// того места, где этот остановился.
		if err := step.run(ctx, &res); err != nil && ctx.Err() == nil {
			res.Incomplete = true
			slog.Error("[reconcile] step failed", "step", step.name, "err", err)
		}
	}
	return res
}

// ----------------------------------------------------------------------------
// Доступ есть — ключ на узле должен быть
// ----------------------------------------------------------------------------

// Причины отправки команды (лейбл reason метрики reconcile_commands_total).
const (
	reasonCredentials = "credentials"
	reasonChanged     = "changed"
	reasonUnconfirmed = "unconfirmed"
	reasonMissing     = "missing"
	reasonNodeLost    = "node_lost"
	reasonRefresh     = "refresh"
	reasonClosed      = "closed"
	reasonStray       = "stray"
)

// reconcileSnapshot — всё, что нужно для решения, прочитанное один раз за
// проход.
type reconcileSnapshot struct {
	now       time.Time
	items     []PoolItem
	servers   map[string][]ServerLoad
	endpoints transportEndpoints
	nodes     map[string]nodeReport
	keys      map[string]nodeKeyList
}

func (r *reconciler) loadSnapshot(ctx context.Context) (*reconcileSnapshot, error) {
	repo := r.svc.repo
	snap := &reconcileSnapshot{now: time.Now().UTC()}
	var err error
	if snap.items, err = repo.ListEnabledPoolItems(ctx); err != nil {
		return nil, err
	}
	if snap.servers, err = repo.LoadServersByCountry(ctx); err != nil {
		return nil, err
	}
	if snap.endpoints, err = r.svc.loadTransportEndpointsStrict(ctx); err != nil {
		return nil, err
	}
	if snap.nodes, err = repo.ListNodeReports(ctx); err != nil {
		return nil, err
	}
	if snap.keys, err = repo.ListNodeKeys(ctx, nodeListMaxAge); err != nil {
		return nil, err
	}
	return snap, nil
}

// nodeOnline — узел сейчас на связи: повторять ему неподтверждённую команду
// имеет смысл.
func (snap *reconcileSnapshot) nodeOnline(nodeID string, ttl time.Duration) bool {
	rep, ok := snap.nodes[nodeID]
	return ok && rep.HeartbeatAt != nil && snap.now.Sub(*rep.HeartbeatAt) <= ttl
}

// userPlan — каким узлам отправить пользователя и почему.
type userPlan struct {
	TelegramID int64
	Nodes      map[string]string // node_id → причина
}

func (p *userPlan) add(nodeID, reason string) {
	if p.Nodes == nil {
		p.Nodes = make(map[string]string, 2)
	}
	if _, ok := p.Nodes[nodeID]; !ok {
		p.Nodes[nodeID] = reason
	}
}

// userCheck — результат сравнения одного пользователя.
type userCheck struct {
	plan userPlan
	// refresh — узлы, где подошёл срок планового обновления.
	refresh []string
	// confirmed — узел → сколько профилей пользователя он подтвердил раньше
	// своего последнего heartbeat.
	confirmed map[string]int
	// lost — узлы, где ключа нет, хотя он должен быть (для метрики).
	lost []string
	// noItems — для пользователя не нашлось ни одного сервера.
	noItems bool
}

// checkUser сравнивает желаемое состояние пользователя с отправленным,
// подтверждённым и фактическим. Чистая функция: все данные в аргументах.
func (r *reconciler) checkUser(snap *reconcileSnapshot, access *AccessState, creds []credentialSyncState, exhausted map[string]struct{}) userCheck {
	out := userCheck{plan: userPlan{TelegramID: access.TelegramID}}

	byItem := make(map[string]*credentialSyncState, len(creds))
	for i := range creds {
		byItem[creds[i].ItemKey] = &creds[i]
	}
	sticky := func(itemKey string) string {
		if c, ok := byItem[itemKey]; ok && c.Enabled {
			return c.ServerKey
		}
		return ""
	}

	items := r.svc.pickItems(snap.items, snap.servers, access.Status, sticky, snap.now)
	out.noItems = len(items) == 0
	feed := make([]FeedItem, 0, len(items))
	for _, item := range items {
		c, ok := byItem[item.ItemKey]
		if !ok || !c.Enabled || c.ServerKey != item.ServerKey || c.NodeID != item.NodeID || c.InboundTag != item.InboundTag {
			out.plan.add(item.NodeID, reasonCredentials)
			continue
		}
		feed = append(feed, FeedItem{PoolItem: item, Credential: c.UserCredential})
	}

	for _, target := range r.svc.buildNodeTargets(access, feed, snap.endpoints, exhausted) {
		states := make([]*credentialSyncState, 0, len(target.ItemKeys))
		for _, key := range target.ItemKeys {
			states = append(states, byItem[key])
		}
		reason, lost := r.checkTarget(snap, access, target, states)
		switch reason {
		case "":
		case reasonRefresh:
			out.refresh = append(out.refresh, target.NodeID)
		default:
			out.plan.add(target.NodeID, reason)
		}
		if lost {
			out.lost = append(out.lost, target.NodeID)
		}
		// В расчёт «сколько профилей должен держать узел» идут только те, кого
		// он подтвердил до своего последнего heartbeat: остальных он может
		// ещё не успеть применить.
		if reason != reasonChanged && snap.nodeOnline(target.NodeID, r.svc.cfg.NodeHeartbeatTTL) &&
			confirmedBefore(states, access.AccessRev, snap.nodes[target.NodeID].HeartbeatAt.Add(-time.Minute)) {
			if out.confirmed == nil {
				out.confirmed = make(map[string]int, 2)
			}
			out.confirmed[target.NodeID] += len(target.Profiles)
		}
	}
	return out
}

// checkTarget решает, нужно ли отправить узлу команду. lost=true — ключа на
// узле нет, хотя времени на доставку было достаточно.
func (r *reconciler) checkTarget(snap *reconcileSnapshot, access *AccessState, target nodeTarget, states []*credentialSyncState) (reason string, lost bool) {
	var lastSent *time.Time
	for _, c := range states {
		if c.DesiredHash != target.Hash || c.AccessRev < access.AccessRev {
			return reasonChanged, false
		}
		if c.LastSentAt != nil && (lastSent == nil || c.LastSentAt.After(*lastSent)) {
			lastSent = c.LastSentAt
		}
	}
	if lastSent != nil && snap.now.Sub(*lastSent) < reconcileResendAfter {
		return "", false // команда только что ушла, ждём подтверждения
	}
	if !snap.nodeOnline(target.NodeID, r.svc.cfg.NodeHeartbeatTTL) {
		return "", false // отправленное ждёт узел в Kafka, повтор ничего не даст
	}
	if !confirmed(states, access.AccessRev) {
		return reasonUnconfirmed, true
	}
	if list, ok := snap.keys[target.NodeID]; ok {
		if _, present := list.Users[access.TelegramID]; !present &&
			confirmedBefore(states, access.AccessRev, list.ListedAt.Add(-nodeListLag)) {
			return reasonMissing, true
		}
	}
	if lastSent == nil || snap.now.Sub(*lastSent) >= r.cfg.RefreshInterval {
		return reasonRefresh, false
	}
	return "", false
}

// confirmed — узел подтвердил последнюю отправленную команду.
func confirmed(states []*credentialSyncState, accessRev int64) bool {
	for _, c := range states {
		if c.LastSyncedRev < accessRev || c.LastSyncedAt == nil {
			return false
		}
		if c.LastSentAt != nil && c.LastSyncedAt.Before(*c.LastSentAt) {
			return false
		}
	}
	return true
}

// confirmedBefore — подтверждение пришло раньше момента at.
func confirmedBefore(states []*credentialSyncState, accessRev int64, at time.Time) bool {
	if !confirmed(states, accessRev) {
		return false
	}
	for _, c := range states {
		if !c.LastSyncedAt.Before(at) {
			return false
		}
	}
	return len(states) > 0
}

// syncActive сравнивает всех пользователей с доступом и отправляет команды
// только там, где есть расхождение.
func (r *reconciler) syncActive(ctx context.Context, res *reconcileResult) error {
	if r.svc.producer == nil {
		return nil
	}
	snap, err := r.loadSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("load snapshot: %w", err)
	}
	if len(snap.items) == 0 {
		return ErrNoPoolItems
	}

	plans, urgent, err := r.planActive(ctx, snap)
	if err != nil {
		return err
	}
	for i := range plans {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p := &plans[i]
		sent, err := r.svc.reconcileSyncUser(ctx, p)
		if err != nil {
			res.Failed++
			slog.Warn("[reconcile] sync failed", "telegram_id", p.TelegramID, "err", err)
		} else if sent {
			for _, reason := range p.Nodes {
				res.Sent[reason]++
				commonmetrics.ReconcileCommandsTotal.WithLabelValues(reason).Inc()
			}
		}
		if i+1 >= reconcileBurst && i+1 < len(plans) {
			pace := r.cfg.Pace
			if urgent {
				pace = reconcileUrgentPace
			}
			if !sleepContext(ctx, pace) {
				return ctx.Err()
			}
		}
	}
	return nil
}

// planActive собирает план отправки по всем пользователям с доступом.
// urgent=true — узел потерял большую часть пользователей.
func (r *reconciler) planActive(ctx context.Context, snap *reconcileSnapshot) (plans []userPlan, urgent bool, err error) {
	var (
		checks       []userCheck
		after        int64
		withoutItems int
		expected     = make(map[string]int)
		lostKeys     = make(map[string]int)
		enforceQuota = r.svc.cfg.CDNQuota.Enabled && r.svc.cfg.CDNQuota.Enforce
	)
	for {
		accesses, err := r.svc.repo.ListActiveAccessesForReconcile(ctx, after, r.cfg.BatchSize)
		if err != nil {
			return nil, false, err
		}
		if len(accesses) == 0 {
			break
		}
		ids := make([]int64, len(accesses))
		for i := range accesses {
			ids[i] = accesses[i].TelegramID
		}
		after = ids[len(ids)-1] // keyset-пагинация

		creds, err := r.svc.repo.ListCredentialSyncStates(ctx, ids)
		if err != nil {
			return nil, false, err
		}
		exhausted := map[int64]map[string]struct{}{}
		if enforceQuota {
			if exhausted, err = r.svc.repo.ListExhaustedQuotaNodes(ctx, ids); err != nil {
				return nil, false, err
			}
		}
		for i := range accesses {
			tg := accesses[i].TelegramID
			c := r.checkUser(snap, &accesses[i], creds[tg], exhausted[tg])
			if c.noItems {
				withoutItems++
			}
			for node, n := range c.confirmed {
				expected[node] += n
			}
			for _, node := range c.lost {
				lostKeys[node]++
			}
			checks = append(checks, c)
		}
		if len(accesses) < r.cfg.BatchSize {
			break
		}
	}

	if withoutItems > 0 {
		slog.Warn("[reconcile] no server available for users with access", "users", withoutItems)
	}

	lostNodes := make(map[string]struct{})
	for node, rep := range snap.nodes {
		commonmetrics.NodeKeysMissing.WithLabelValues(node).Set(float64(lostKeys[node]))
		if rep.AppliedProfiles == nil || !snap.nodeOnline(node, r.svc.cfg.NodeHeartbeatTTL) {
			continue
		}
		resend, major := r.trackShortage(node, expected[node], *rep.AppliedProfiles, snap.now)
		if resend {
			lostNodes[node] = struct{}{}
			urgent = urgent || major
			slog.Warn("[reconcile] node holds fewer profiles than it confirmed, resending its users",
				"node_id", node, "expected", expected[node], "applied", *rep.AppliedProfiles)
		}
	}

	refreshLeft := r.refreshLimit(len(checks))
	for i := range checks {
		c := &checks[i]
		for node := range c.confirmed {
			if _, ok := lostNodes[node]; ok {
				c.plan.add(node, reasonNodeLost)
			}
		}
		if len(c.refresh) > 0 && refreshLeft > 0 {
			refreshLeft--
			for _, node := range c.refresh {
				c.plan.add(node, reasonRefresh)
			}
		}
		if len(c.plan.Nodes) > 0 {
			plans = append(plans, c.plan)
		}
	}
	return plans, urgent, nil
}

// refreshLimit — сколько пользователей обновить за проход в плановом порядке.
// Вдвое больше, чем нужно, чтобы успеть всех за RefreshInterval: так волна
// одновременных отправок (например, после смены настроек) за сутки
// размазывается, а не повторяется.
func (r *reconciler) refreshLimit(users int) int {
	perPass := float64(users) * float64(r.cfg.Interval) / float64(r.cfg.RefreshInterval)
	return int(math.Ceil(perPass*2)) + 1
}

// nodeShortage — узел держит меньше профилей, чем подтвердил.
type nodeShortage struct {
	passes  int
	nextAt  time.Time
	backoff time.Duration
}

// trackShortage решает, пора ли заново отправить пользователей узла. Небольшую
// недостачу подтверждает второй проход подряд; потеря больше половины профилей
// (узел переустановлен, state.json утерян) — повод действовать сразу. Если
// отправка не помогла (на узле нет одного из инбаундов), следующая попытка —
// через час, дальше раз в два часа: когда инбаунд вернётся, ключи на нём
// появятся сами.
func (r *reconciler) trackShortage(node string, expected, applied int, now time.Time) (resend, major bool) {
	if applied >= expected {
		delete(r.shortages, node)
		return false, false
	}
	st, ok := r.shortages[node]
	if !ok {
		st = &nodeShortage{backoff: shortageRetryMin}
		r.shortages[node] = st
	}
	st.passes++
	major = applied*2 < expected
	if now.Before(st.nextAt) || (!major && st.passes < 2) {
		return false, major
	}
	st.nextAt = now.Add(st.backoff)
	st.backoff = min(st.backoff*2, shortageRetryMax)
	return true, major
}

// reconcileSyncUser отправляет пользователя узлам из плана. Доступ
// перечитывается под блокировкой: между сравнением и отправкой подписка могла
// закончиться, и тогда включать учётку обратно нельзя. false — доступа уже нет.
func (s *Service) reconcileSyncUser(ctx context.Context, plan *userPlan) (bool, error) {
	tx, err := s.repo.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.repo.LockUserAccessTx(ctx, tx, plan.TelegramID); err != nil {
		return false, err
	}
	access, err := s.repo.GetActiveAccessTx(ctx, tx, plan.TelegramID)
	if err != nil || access == nil {
		return false, err
	}
	nodes := make(map[string]struct{}, len(plan.Nodes))
	for node := range plan.Nodes {
		nodes[node] = struct{}{}
	}
	if _, err := s.ensureUserCredentialsAndSyncTx(ctx, tx, access, nodes); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx: %w", err)
	}
	return true, nil
}

// ----------------------------------------------------------------------------
// Доступа нет — ключа на узле быть не должно
// ----------------------------------------------------------------------------

// errTooManyUnknown — слишком много «неизвестных» людей: похоже не на забытые
// ключи, а на неполную базу (например, идёт восстановление из копии).
var errTooManyUnknown = errors.New("too many unknown users, refusing to revoke")

// unknownLimit — сколько неизвестных людей допустимо отозвать из total.
func unknownLimit(total int) int { return max(10, total/10) }

// revokeClosed отзывает доступ у людей без подписки, чьи учётки остались
// включёнными: событие о закрытии не дошло.
func (r *reconciler) revokeClosed(ctx context.Context, res *reconcileResult) error {
	if r.svc.producer == nil {
		return nil
	}
	closed, err := r.svc.repo.ListClosedAccessesWithCredentials(ctx, closedAccessSettle, closedAccessBatch)
	if err != nil {
		return err
	}
	unknown := 0
	for _, a := range closed {
		if !a.Known {
			unknown++
		}
	}
	skipUnknown := false
	if unknown > 0 {
		total, err := r.svc.repo.CountEnabledCredentialUsers(ctx)
		if err != nil {
			return err
		}
		if unknown > unknownLimit(total) {
			skipUnknown = true
			slog.Error("[reconcile] credentials without a subscription row", "users", unknown, "total", total, "err", errTooManyUnknown)
		}
	}
	for _, a := range closed {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !a.Known && skipUnknown {
			continue
		}
		done, err := r.svc.revokeClosedUser(ctx, a.TelegramID)
		if err != nil {
			res.Failed++
			slog.Warn("[reconcile] revoke closed access failed", "telegram_id", a.TelegramID, "err", err)
			continue
		}
		if done {
			res.Closed++
			commonmetrics.ReconcileCommandsTotal.WithLabelValues(reasonClosed).Inc()
			slog.Warn("[reconcile] access was closed without a revoke, revoked now", "telegram_id", a.TelegramID)
		}
	}
	return nil
}

// revokeClosedUser проводит отзыв обычным путём (ApplySuspended) для человека,
// чьё закрытие подписки до оркестратора не дошло.
func (s *Service) revokeClosedUser(ctx context.Context, telegramID int64) (bool, error) {
	tx, err := s.repo.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.repo.LockUserAccessTx(ctx, tx, telegramID); err != nil {
		return false, err
	}
	state, rev, closed, err := s.repo.GetClosedAccessTx(ctx, tx, telegramID)
	if err != nil || !closed {
		return false, err
	}
	if state != nil {
		projection := &AccessState{TelegramID: telegramID, Status: "expired", AccessUntil: state.AccessUntil, AccessRev: rev, CountryCode: "ALL"}
		if err := s.repo.UpsertAccessProjectionTx(ctx, tx, projection, "reconcile.closed", time.Now().UTC()); err != nil {
			return false, err
		}
	}
	if err := s.publishRevokeCommands(ctx, tx, telegramID, rev, "reconcile_closed"); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx: %w", err)
	}
	return true, nil
}

// revokeStrays снимает с узлов ключи, которым не соответствует выданный доступ.
func (r *reconciler) revokeStrays(ctx context.Context, res *reconcileResult) error {
	if r.svc.producer == nil {
		return nil
	}
	rows, err := r.svc.repo.ListStrayNodeKeys(ctx, nodeListMaxAge)
	if err != nil {
		return err
	}
	lists, err := r.svc.repo.ListNodeKeys(ctx, nodeListMaxAge)
	if err != nil {
		return err
	}

	seen := make(map[strayKey]int, len(rows))
	byNode := make(map[string]int)
	unknown := make(map[string]int)
	for _, k := range rows {
		seen[k.strayKey] = r.strays[k.strayKey] + 1
		byNode[k.NodeID]++
		if k.Kind == strayUnknown {
			unknown[k.NodeID]++
		}
	}
	r.strays = seen

	commonmetrics.NodeKeysStray.Reset()
	for node := range lists {
		commonmetrics.NodeKeysStray.WithLabelValues(node).Set(float64(byNode[node]))
	}
	for node, n := range unknown {
		if total := len(lists[node].Users); n > unknownLimit(total) {
			slog.Error("[reconcile] unknown keys on node", "node_id", node, "unknown", n, "total", total, "err", errTooManyUnknown)
		}
	}

	sort.SliceStable(rows, func(i, j int) bool { return rows[i].NodeID < rows[j].NodeID })
	revoked := make(map[string]int)
	for _, k := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if seen[k.strayKey] < strayConfirmPasses {
			continue
		}
		if k.Kind == strayUnknown && unknown[k.NodeID] > unknownLimit(len(lists[k.NodeID].Users)) {
			continue
		}
		done, err := r.svc.revokeStrayKey(ctx, k.strayKey)
		if err != nil {
			res.Failed++
			slog.Warn("[reconcile] revoke stray key failed", "telegram_id", k.TelegramID, "node_id", k.NodeID, "err", err)
			continue
		}
		if done {
			res.Strays++
			revoked[k.NodeID]++
			commonmetrics.ReconcileCommandsTotal.WithLabelValues(reasonStray).Inc()
		}
	}
	for node, n := range revoked {
		slog.Warn("[reconcile] keys without access revoked from node", "node_id", node, "keys", n)
	}
	return nil
}

// revokeStrayKey отправляет узлу отзыв одного лишнего ключа. Список профилей
// пустой: узел сам снимает все профили этого человека, которые держит, —
// инбаунды убранного узла Центру уже неизвестны. false — ключ уже законен.
func (s *Service) revokeStrayKey(ctx context.Context, key strayKey) (bool, error) {
	tx, err := s.repo.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.repo.LockUserAccessTx(ctx, tx, key.TelegramID); err != nil {
		return false, err
	}
	kind, rev, err := s.repo.ClassifyNodeKeyTx(ctx, tx, key)
	if err != nil || kind == "" {
		return false, err
	}
	if kind == strayUnknown {
		rev = strayUnknownRev
	}
	cmd := kafkacontracts.NodeRevokeUserCommand{
		Type:       kafkacontracts.VPNCommandNodeRevokeUser,
		CommandID:  uuid.NewString(),
		NodeID:     key.NodeID,
		TelegramID: key.TelegramID,
		AccessRev:  rev,
		Reason:     "reconcile_" + string(kind),
		CreatedAt:  time.Now().UTC(),
	}
	if err := outbox.AddTx(ctx, tx, outbox.Event{
		AggregateType: "vpn-command",
		AggregateID:   key.NodeID,
		Topic:         commonkafka.TopicVPNCommands,
		MessageKey:    key.NodeID,
		EventType:     string(cmd.Type),
		Payload:       &cmd,
	}); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx: %w", err)
	}
	return true, nil
}

// sleepContext ждёт d или отмены контекста; false — контекст отменён.
func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
