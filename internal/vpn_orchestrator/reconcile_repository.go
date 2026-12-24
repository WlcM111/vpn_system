package vpn_orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Запросы сверки узлов (reconcile): что отправляли узлу, что он подтвердил и
// какие ключи держит на самом деле.
// ============================================================================

// credentialSyncState — учётка пользователя на узле вместе с историей её
// отправки: что ушло узлу последним и что узел подтвердил.
type credentialSyncState struct {
	UserCredential

	// DesiredHash — отпечаток профилей последней отправленной команды
	// (см. nodeTarget.Hash). Пусто — команда ещё не отправлялась.
	DesiredHash   string
	LastSentAt    *time.Time
	LastSyncedRev int64
	LastSyncedAt  *time.Time
}

// ListCredentialSyncStates возвращает учётки пользователей (включённые и
// выключенные), сгруппированные по telegram_id.
func (r *Repository) ListCredentialSyncStates(ctx context.Context, telegramIDs []int64) (map[int64][]credentialSyncState, error) {
	out := make(map[int64][]credentialSyncState, len(telegramIDs))
	if len(telegramIDs) == 0 {
		return out, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT telegram_id, item_key, server_key, node_id, inbound_tag,
		       email, vless_uuid, access_rev, enabled,
		       desired_hash, last_sent_at, last_synced_rev, last_synced_at
		FROM vpn_user_node_credentials
		WHERE telegram_id = ANY($1::bigint[])
		ORDER BY telegram_id, item_key
	`, telegramIDs)
	if err != nil {
		return nil, fmt.Errorf("list credential sync states: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var c credentialSyncState
		if err := rows.Scan(
			&c.TelegramID, &c.ItemKey, &c.ServerKey, &c.NodeID, &c.InboundTag,
			&c.Email, &c.VLESSUUID, &c.AccessRev, &c.Enabled,
			&c.DesiredHash, &c.LastSentAt, &c.LastSyncedRev, &c.LastSyncedAt,
		); err != nil {
			return nil, fmt.Errorf("scan credential sync state: %w", err)
		}
		out[c.TelegramID] = append(out[c.TelegramID], c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate credential sync states: %w", err)
	}
	return out, nil
}

// MarkCredentialsSentTx запоминает, какие профили отправлены узлу: по этой
// отметке reconcile понимает, что повторять команду не нужно.
func (r *Repository) MarkCredentialsSentTx(ctx context.Context, tx pgx.Tx, telegramID int64, nodeID string, itemKeys []string, hash string) error {
	_, err := tx.Exec(ctx, `
		UPDATE vpn_user_node_credentials
		SET desired_hash = $4,
		    last_sent_at = now(),
		    updated_at = now()
		WHERE telegram_id = $1
		  AND node_id = $2
		  AND item_key = ANY($3::text[])
	`, telegramID, nodeID, itemKeys, hash)
	if err != nil {
		return fmt.Errorf("mark credentials sent tx tg=%d node=%s: %w", telegramID, nodeID, err)
	}
	return nil
}

// nodeReport — что узел последний раз сообщил о себе в heartbeat.
type nodeReport struct {
	HeartbeatAt *time.Time
	// AppliedProfiles — сколько профилей узел держит; nil — ещё не сообщал.
	AppliedProfiles *int
}

// ListNodeReports возвращает последние heartbeat включённых узлов по node_id.
func (r *Repository) ListNodeReports(ctx context.Context) (map[string]nodeReport, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT node_id, last_heartbeat_at, applied_profiles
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
		if err := rows.Scan(&nodeID, &rep.HeartbeatAt, &rep.AppliedProfiles); err != nil {
			return nil, fmt.Errorf("scan node report: %w", err)
		}
		out[nodeID] = rep
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node reports: %w", err)
	}
	return out, nil
}

// nodeKeyList — последний список людей, чьи ключи узел держит включёнными.
type nodeKeyList struct {
	ListedAt time.Time
	Users    map[int64]struct{}
}

// ListNodeKeys возвращает последний список ключей каждого узла.
//
// Источник — отчёты о трафике: агент раз в минуту присылает строку на каждый
// включённый ключ, даже без трафика, и ApplyNodeTraffic записывает весь отчёт
// одной транзакцией. Поэтому у всех строк последнего списка одно и то же
// updated_at, а строка с более старым updated_at — ключ, которого в последнем
// списке уже нет. Списки старше maxAge не возвращаются: по ним нельзя судить,
// что на узле сейчас.
func (r *Repository) ListNodeKeys(ctx context.Context, maxAge time.Duration) (map[string]nodeKeyList, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT t.node_id, t.telegram_id, t.updated_at
		FROM vpn_user_traffic_node t
		JOIN (
			SELECT node_id, max(updated_at) AS listed_at
			FROM vpn_user_traffic_node
			GROUP BY node_id
		) l ON l.node_id = t.node_id AND l.listed_at = t.updated_at
		WHERE l.listed_at > now() - $1::interval
	`, maxAge.String())
	if err != nil {
		return nil, fmt.Errorf("list node keys: %w", err)
	}
	defer rows.Close()

	out := make(map[string]nodeKeyList)
	for rows.Next() {
		var nodeID string
		var telegramID int64
		var listedAt time.Time
		if err := rows.Scan(&nodeID, &telegramID, &listedAt); err != nil {
			return nil, fmt.Errorf("scan node key: %w", err)
		}
		list, ok := out[nodeID]
		if !ok {
			list = nodeKeyList{ListedAt: listedAt, Users: make(map[int64]struct{})}
		}
		list.Users[telegramID] = struct{}{}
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
			FROM vpn_user_node_credentials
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
)

type strayKey struct {
	NodeID     string
	TelegramID int64
}

type strayKeyRow struct {
	strayKey
	Kind strayKeyKind
}

// ListStrayNodeKeys сравнивает последние списки ключей всех узлов, которые
// выходят на связь (в том числе убранных из vpn_servers), с выданным доступом
// и возвращает ключи, которых на узле быть не должно.
//
// Ключ законен, если для пары (человек, узел) есть включённая учётка. Ключ
// человека с действующей подпиской на рабочем узле без учётки сюда не входит:
// его приложение могло ещё не обновить подписку после смены сервера, а при
// окончании доступа такой ключ станет strayNoAccess и будет снят.
//
// Пустая vpn_servers — это неполная база, а не вывод всех узлов разом: в таком
// случае ни один узел убранным не считается.
func (r *Repository) ListStrayNodeKeys(ctx context.Context, maxAge time.Duration) ([]strayKeyRow, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT t.node_id, t.telegram_id,
		       CASE
		           WHEN us.telegram_id IS NULL THEN 'unknown'
		           WHEN us.status IN ('expired', 'none') THEN 'no_access'
		           ELSE 'node_retired'
		       END AS kind
		FROM vpn_user_traffic_node t
		JOIN (
			SELECT node_id, max(updated_at) AS listed_at
			FROM vpn_user_traffic_node
			GROUP BY node_id
		) l ON l.node_id = t.node_id AND l.listed_at = t.updated_at
		LEFT JOIN user_subscriptions us ON us.telegram_id = t.telegram_id
		WHERE l.listed_at > now() - $1::interval
		  AND NOT EXISTS (
		        SELECT 1 FROM vpn_user_node_credentials c
		        WHERE c.telegram_id = t.telegram_id AND c.node_id = t.node_id AND c.enabled
		  )
		  AND (
		        us.telegram_id IS NULL
		     OR us.status IN ('expired', 'none')
		     OR (NOT EXISTS (SELECT 1 FROM vpn_servers s WHERE s.node_id = t.node_id)
		         AND EXISTS (SELECT 1 FROM vpn_servers))
		  )
		ORDER BY t.node_id, t.telegram_id
	`, maxAge.String())
	if err != nil {
		return nil, fmt.Errorf("list stray node keys: %w", err)
	}
	defer rows.Close()

	var out []strayKeyRow
	for rows.Next() {
		var k strayKeyRow
		var kind string
		if err := rows.Scan(&k.NodeID, &k.TelegramID, &kind); err != nil {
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
// в транзакции, которая отправит отзыв. Пустой kind — ключ уже законен
// (человек оплатил или получил доступ после выборки).
//
// rev — ревизия доступа для команды узлу: узел игнорирует команду с ревизией
// ниже применённой.
func (r *Repository) ClassifyNodeKeyTx(ctx context.Context, tx pgx.Tx, key strayKey) (kind strayKeyKind, rev int64, err error) {
	var status sql.NullString
	var accessRev sql.NullInt64
	var assigned, nodeKnown bool
	err = tx.QueryRow(ctx, `
		SELECT us.status, us.access_rev,
		       EXISTS (
		           SELECT 1 FROM vpn_user_node_credentials c
		           WHERE c.telegram_id = $1::bigint AND c.node_id = $2::text AND c.enabled
		       ),
		       EXISTS (SELECT 1 FROM vpn_servers s WHERE s.node_id = $2::text)
		           OR NOT EXISTS (SELECT 1 FROM vpn_servers)
		FROM (SELECT $1::bigint AS telegram_id) q
		LEFT JOIN user_subscriptions us ON us.telegram_id = q.telegram_id
	`, key.TelegramID, key.NodeID).Scan(&status, &accessRev, &assigned, &nodeKnown)
	if err != nil {
		return "", 0, fmt.Errorf("classify node key tg=%d node=%s: %w", key.TelegramID, key.NodeID, err)
	}
	switch {
	case assigned:
		return "", 0, nil
	case !status.Valid:
		return strayUnknown, 0, nil
	case status.String == "expired" || status.String == "none":
		return strayNoAccess, accessRev.Int64, nil
	case !nodeKnown:
		return strayNodeRetired, accessRev.Int64, nil
	default:
		return "", 0, nil
	}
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
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(max(access_rev), 0)
		FROM vpn_user_node_credentials
		WHERE telegram_id = $1
	`, telegramID).Scan(&rev); err != nil {
		return nil, 0, false, fmt.Errorf("get credentials rev tg=%d: %w", telegramID, err)
	}
	return nil, rev, true, nil
}

// CountEnabledCredentialUsers — у скольких людей есть включённые учётки.
func (r *Repository) CountEnabledCredentialUsers(ctx context.Context) (int, error) {
	var n int
	if err := r.pool.QueryRow(ctx, `
		SELECT count(DISTINCT telegram_id) FROM vpn_user_node_credentials WHERE enabled = true
	`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count enabled credential users: %w", err)
	}
	return n, nil
}
