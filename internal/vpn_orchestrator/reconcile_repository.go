package vpn_orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Запросы сверки узлов (reconcile): что отправляли узлу, что он подтвердил и
// какие ключи держит на самом деле.
// ============================================================================

// nodeReport — что узел последний раз сообщил о себе в heartbeat.
type nodeReport struct {
	HeartbeatAt *time.Time
	// AppliedProfiles — сколько профилей узел держит; nil — ещё не сообщал.
	AppliedProfiles *int
	AgentVersion    string
}

// keepsConnections — повторно присланный ключ агент оставляет как есть. До
// версии 1.2.0 он удалял учётку и добавлял её заново, а Xray 26.12 при удалении
// обрывает все соединения человека; приложение на Hysteria2 после этого не
// работало, пока человек не переподключится сам.
func (n nodeReport) keepsConnections() bool {
	var major, minor int
	if _, err := fmt.Sscanf(n.AgentVersion, "vpn-node-agent/%d.%d", &major, &minor); err != nil {
		return false
	}
	return major > 1 || major == 1 && minor >= 2
}

// ListNodeReports возвращает последние heartbeat включённых узлов по node_id.
func (r *Repository) ListNodeReports(ctx context.Context) (map[string]nodeReport, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT node_id, last_heartbeat_at, applied_profiles, agent_version
		FROM vpn_servers
		WHERE enabled = true AND node_id <> ''
	`)
	if err != nil {
		return nil, fmt.Errorf("list node reports: %w", err)
	}
	defer rows.Close()

	out := make(map[string]nodeReport)
	for rows.Next() {
		var nodeID string
		var rep nodeReport
		if err := rows.Scan(&nodeID, &rep.HeartbeatAt, &rep.AppliedProfiles, &rep.AgentVersion); err != nil {
			return nil, fmt.Errorf("scan node report: %w", err)
		}
		out[nodeID] = rep
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node reports: %w", err)
	}
	return out, nil
}

// nodeKeyList — ключи, которые узел назвал в последнем отчёте: столько он
// держит включёнными.
type nodeKeyList struct {
	ListedAt time.Time
	Emails   map[string]struct{}
	// Accounts — скольким людям они принадлежат.
	Accounts int
}

// ListNodeKeys возвращает последний список ключей каждого узла.
//
// Источник — отчёты о трафике: агент раз в минуту присылает строку на каждый
// включённый ключ, даже без трафика. Списки старше maxAge не возвращаются: по
// ним нельзя судить, что на узле сейчас.
func (r *Repository) ListNodeKeys(ctx context.Context, maxAge time.Duration) (map[string]nodeKeyList, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT node_id, reported_at, listed_keys,
		       (SELECT count(DISTINCT a) FROM unnest(listed_accounts) AS a)
		FROM vpn_node_telemetry
		WHERE updated_at > now() - $1::interval AND listed_keys IS NOT NULL
	`, maxAge.String())
	if err != nil {
		return nil, fmt.Errorf("list node keys: %w", err)
	}
	defer rows.Close()

	out := make(map[string]nodeKeyList)
	for rows.Next() {
		var nodeID string
		var list nodeKeyList
		var emails []string
		if err := rows.Scan(&nodeID, &list.ListedAt, &emails, &list.Accounts); err != nil {
			return nil, fmt.Errorf("scan node keys: %w", err)
		}
		list.Emails = make(map[string]struct{}, len(emails))
		for _, email := range emails {
			list.Emails[email] = struct{}{}
		}
		out[nodeID] = list
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node keys: %w", err)
	}
	return out, nil
}

// ListExhaustedQuotaNodes возвращает узлы с исчерпанной CDN-квотой для набора
// пользователей (пакетный вариант ExhaustedNodesForUser).
func (r *Repository) ListExhaustedQuotaNodes(ctx context.Context, telegramIDs []int64) (map[int64]map[string]struct{}, error) {
	out := make(map[int64]map[string]struct{})
	if len(telegramIDs) == 0 {
		return out, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT telegram_id, node_id
		FROM vpn_user_cdn_quota
		WHERE telegram_id = ANY($1::bigint[]) AND state = 'exhausted'
	`, telegramIDs)
	if err != nil {
		return nil, fmt.Errorf("list exhausted quota nodes: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var telegramID int64
		var nodeID string
		if err := rows.Scan(&telegramID, &nodeID); err != nil {
			return nil, fmt.Errorf("scan exhausted quota node: %w", err)
		}
		if out[telegramID] == nil {
			out[telegramID] = make(map[string]struct{})
		}
		out[telegramID][nodeID] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate exhausted quota nodes: %w", err)
	}
	return out, nil
}

// closedAccess — человек без действующей подписки, у которого остались
// включённые учётки.
type closedAccess struct {
	TelegramID int64
	// Known=false — строки подписки нет вообще.
	Known bool
}

// ListClosedAccessesWithCredentials ищет включённые учётки у людей без
// подписки. В штатном ходе их не бывает: закрытие подписки публикует событие,
// и ApplySuspended выключает учётки той же транзакцией, что шлёт команды
// узлам. Это страховка на случай потерянного события.
//
// settle — сколько ждать после закрытия, чтобы не опережать обычный путь.
func (r *Repository) ListClosedAccessesWithCredentials(ctx context.Context, settle time.Duration, limit int) ([]closedAccess, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT c.telegram_id, us.telegram_id IS NOT NULL
		FROM (
			SELECT telegram_id, max(updated_at) AS updated_at
			FROM vpn_device_credentials
			WHERE enabled = true
			GROUP BY telegram_id
		) c
		LEFT JOIN user_subscriptions us ON us.telegram_id = c.telegram_id
		WHERE (us.telegram_id IS NULL AND c.updated_at < now() - $1::interval)
		   OR (us.status IN ('expired', 'none') AND us.updated_at < now() - $1::interval)
		ORDER BY c.telegram_id
		LIMIT $2
	`, settle.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("list closed accesses with credentials: %w", err)
	}
	defer rows.Close()

	var out []closedAccess
	for rows.Next() {
		var a closedAccess
		if err := rows.Scan(&a.TelegramID, &a.Known); err != nil {
			return nil, fmt.Errorf("scan closed access: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate closed accesses: %w", err)
	}
	return out, nil
}

// strayKeyKind — почему ключ на узле лишний.
type strayKeyKind string

const (
	// strayNoAccess — у человека нет действующей подписки.
	strayNoAccess strayKeyKind = "no_access"
	// strayUnknown — человека нет в базе.
	strayUnknown strayKeyKind = "unknown"
	// strayNodeRetired — узел убран из vpn_servers: подписка на него больше не
	// ведёт, и отзывать его ключи при окончании доступа некому.
	strayNodeRetired strayKeyKind = "node_retired"
	// strayDeviceOff — подписка действует, но устройство отключено.
	strayDeviceOff strayKeyKind = "device_off"
)

// strayKey — что снять с узла. Email пуст — всё, что узел держит для человека;
// заполнен — ключ одного отключённого устройства.
type strayKey struct {
	NodeID string
	// TelegramID — владелец, каким его знает узел: после объединения аккаунтов
	// это может быть прежний номер.
	TelegramID int64
	Email      string
}

type strayKeyRow struct {
	strayKey
	Kind strayKeyKind
	// Rev — ревизия для команды: узел игнорирует команду с ревизией ниже
	// применённой.
	Rev int64
	// AccountID — действующий аккаунт владельца.
	AccountID int64
}

// ListStrayNodeKeys сравнивает последние списки ключей всех узлов, которые
// выходят на связь (в том числе убранных из vpn_servers), с выданным доступом
// и возвращает ключи, которых на узле быть не должно.
//
// Ключ законен, если устройству выдана включённая учётка на этом узле. Ключ
// действующего устройства на рабочем узле без такой учётки сюда не входит: его
// приложение могло ещё не обновить подписку после смены сервера, а когда доступ
// закончится или устройство отключат, ключ станет лишним и будет снят.
//
// Пустая vpn_servers — это неполная база, а не вывод всех узлов разом: в таком
// случае ни один узел убранным не считается.
//
// Устройство узнаётся по учётке, а если её уже нет — по имени ключа
// (deviceEmail); ключи прежней версии (tg-…) принадлежат общему ключу аккаунта.
func (r *Repository) ListStrayNodeKeys(ctx context.Context, maxAge time.Duration) ([]strayKeyRow, error) {
	return r.strayKeys(ctx, maxAge, "", 0)
}

// strayKeys — то же для одного человека на одном узле (nodeID и telegramID) либо
// для всех (пустые значения).
func (r *Repository) strayKeys(ctx context.Context, maxAge time.Duration, nodeID string, telegramID int64) ([]strayKeyRow, error) {
	rows, err := r.q.Query(ctx, `
		WITH listed AS (
			SELECT t.node_id, k.telegram_id, regexp_replace(k.email, '-cdn@', '@') AS email,
			       COALESCE(a.merged_into, k.telegram_id) AS account_id
			FROM vpn_node_telemetry t
			CROSS JOIN LATERAL unnest(t.listed_keys, t.listed_accounts) AS k (email, telegram_id)
			LEFT JOIN accounts a ON a.account_id = k.telegram_id
			WHERE t.updated_at > now() - $1::interval
			  AND ($2::text = '' OR t.node_id = $2::text)
			  AND ($3::bigint = 0 OR k.telegram_id = $3::bigint)
		), keys AS (
			SELECT l.node_id, l.telegram_id, l.email, l.account_id, c.access_rev,
			       COALESCE(c.device_id, substring(l.email FROM '^dev-([0-9]{1,18})-')::bigint) AS device_id
			FROM listed l
			LEFT JOIN vpn_device_credentials c ON c.email = l.email
			WHERE NOT COALESCE(c.enabled AND c.node_id = l.node_id, false)
		), judged AS (
			SELECT k.*, us.access_rev AS user_rev,
			       CASE
			           WHEN us.telegram_id IS NULL THEN 'unknown'
			           WHEN us.status IN ('expired', 'none') THEN 'no_access'
			           WHEN NOT EXISTS (SELECT 1 FROM vpn_servers s WHERE s.node_id = k.node_id)
			                AND EXISTS (SELECT 1 FROM vpn_servers) THEN 'node_retired'
			           WHEN NOT EXISTS (
			               SELECT 1 FROM subscription_devices d
			               WHERE d.status = 'active'
			                 AND (d.id = k.device_id OR (k.device_id IS NULL AND d.account_id = k.account_id AND d.kind = 'shared'))
			           ) THEN 'device_off'
			           ELSE ''
			       END AS kind
			FROM keys k
			LEFT JOIN user_subscriptions us ON us.telegram_id = k.account_id
		)
		SELECT node_id, telegram_id, CASE WHEN kind = 'device_off' THEN email ELSE '' END AS email, kind,
		       GREATEST(max(user_rev), max(access_rev), 0), max(account_id)
		FROM judged
		WHERE kind <> ''
		GROUP BY 1, 2, 3, 4
		ORDER BY 1, 2, 3
	`, maxAge.String(), nodeID, telegramID)
	if err != nil {
		return nil, fmt.Errorf("list stray node keys: %w", err)
	}
	defer rows.Close()

	var out []strayKeyRow
	for rows.Next() {
		var k strayKeyRow
		var kind string
		if err := rows.Scan(&k.NodeID, &k.TelegramID, &k.Email, &kind, &k.Rev, &k.AccountID); err != nil {
			return nil, fmt.Errorf("scan stray node key: %w", err)
		}
		k.Kind = strayKeyKind(kind)
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stray node keys: %w", err)
	}
	return out, nil
}

// ClassifyNodeKeyTx повторяет проверку ListStrayNodeKeys для одного ключа —
// в транзакции, которая отправит отзыв. false — ключ уже законен (человек
// оплатил или вернул устройство после выборки).
func (r *Repository) ClassifyNodeKeyTx(ctx context.Context, tx pgx.Tx, key strayKey, maxAge time.Duration) (strayKeyRow, bool, error) {
	rows, err := r.in(tx).strayKeys(ctx, maxAge, key.NodeID, key.TelegramID)
	if err != nil {
		return strayKeyRow{}, false, err
	}
	for _, row := range rows {
		if row.strayKey == key {
			return row, true, nil
		}
	}
	return strayKeyRow{}, false, nil
}

// ListNodeInbounds — под какими серверами и инбаундами ключ email мог быть
// заведён на узле: серверы и пул-айтемы узла, в том числе выключенные, и
// последняя учётка самого ключа.
func (r *Repository) ListNodeInbounds(ctx context.Context, nodeID, email string) ([]UserCredential, error) {
	rows, err := r.q.Query(ctx, `
		SELECT s.server_key, COALESCE(NULLIF(btrim(p.inbound_tag), ''), s.default_inbound_tag)
		FROM vpn_servers s
		LEFT JOIN vpn_pool_items p ON p.server_key = s.server_key
		WHERE s.node_id = $1
		UNION
		SELECT server_key, inbound_tag FROM vpn_device_credentials WHERE email = $2 AND node_id = $1
		ORDER BY 1, 2
	`, nodeID, email)
	if err != nil {
		return nil, fmt.Errorf("list node inbounds: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UserCredential, error) {
		c := UserCredential{NodeID: nodeID, Email: email}
		err := row.Scan(&c.ServerKey, &c.InboundTag)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("list node inbounds: %w", err)
	}
	return out, nil
}

// LockUserAccessTx блокирует проекцию доступа пользователя до конца
// транзакции. Обработчики событий подписки начинают с записи этой же строки,
// поэтому сверка и событие одного пользователя выполняются по очереди, и
// команды узлу уходят в том же порядке.
func (r *Repository) LockUserAccessTx(ctx context.Context, tx pgx.Tx, telegramID int64) error {
	if _, err := tx.Exec(ctx, `
		SELECT 1 FROM vpn_user_access WHERE telegram_id = $1 FOR UPDATE
	`, telegramID); err != nil {
		return fmt.Errorf("lock user access tg=%d: %w", telegramID, err)
	}
	return nil
}

// GetActiveAccessTx перечитывает подписку пользователя с тем же условием, что
// ListActiveAccessesForReconcile. nil — доступа уже нет.
func (r *Repository) GetActiveAccessTx(ctx context.Context, tx pgx.Tx, telegramID int64) (*AccessState, error) {
	row := tx.QueryRow(ctx, `
		SELECT telegram_id, status, expires_at, grace_until, access_rev, country_code
		FROM user_subscriptions
		WHERE telegram_id = $1
		  AND (
		        (status IN ('trial', 'active') AND (expires_at IS NULL OR expires_at > now()))
		     OR (status = 'grace' AND (grace_until IS NULL OR grace_until > now()))
		      )
	`, telegramID)
	state, err := scanAccessState(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get active access tg=%d: %w", telegramID, err)
	}
	return state, nil
}

// GetClosedAccessTx перечитывает подписку пользователя перед страховочным
// отзывом. closed=false — подписка снова действует, отзывать нечего.
//
// state=nil при closed=true — строки подписки нет; тогда rev берётся из самих
// учёток: это последняя ревизия, которую видел узел.
func (r *Repository) GetClosedAccessTx(ctx context.Context, tx pgx.Tx, telegramID int64) (state *AccessState, rev int64, closed bool, err error) {
	row := tx.QueryRow(ctx, `
		SELECT telegram_id, status, expires_at, grace_until, access_rev, country_code
		FROM user_subscriptions
		WHERE telegram_id = $1
	`, telegramID)
	state, err = scanAccessState(row)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, false, fmt.Errorf("get closed access tg=%d: %w", telegramID, err)
	}
	if err == nil {
		closed = state.Status == "expired" || state.Status == "none"
		return state, state.AccessRev, closed, nil
	}
	if rev, err = r.AccountCredentialsRevTx(ctx, tx, telegramID); err != nil {
		return nil, 0, false, err
	}
	return nil, rev, true, nil
}

// CountEnabledCredentialUsers — у скольких людей есть включённые учётки.
func (r *Repository) CountEnabledCredentialUsers(ctx context.Context) (int, error) {
	var n int
	if err := r.pool.QueryRow(ctx, `
		SELECT count(DISTINCT telegram_id) FROM vpn_device_credentials WHERE enabled = true
	`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count enabled credential users: %w", err)
	}
	return n, nil
}
