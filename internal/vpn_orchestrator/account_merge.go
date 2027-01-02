package vpn_orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"

	"github.com/jackc/pgx/v5"
)

// ============================================================================
// Объединение аккаунтов (internal/merge) на стороне узлов.
//
// Права уже сложены. Здесь ключи поглощённого аккаунта переходят к оставшемуся
// — с прежними UUID, поэтому приложения ничего не замечают, — складываются
// трафик и расход CDN, и узлы получают ключи под общим номером и с общим сроком.
// Повтор события ничего не прибавляет: переносить уже нечего.
// ============================================================================

// ApplyMerged применяет объединение аккаунтов.
func (s *Service) ApplyMerged(ctx context.Context, tx pgx.Tx, event *kafkacontracts.SubscriptionMergedEvent) error {
	if event == nil || event.FromTelegramID == 0 || event.FromTelegramID == event.TelegramID {
		return nil
	}
	to, err := s.repo.in(tx).EffectiveAccount(ctx, event.TelegramID)
	if err != nil {
		return err
	}
	from := event.FromTelegramID
	for _, id := range []int64{min(to, from), max(to, from)} {
		if err := s.repo.LockUserAccessTx(ctx, tx, id); err != nil {
			return err
		}
	}
	if err := s.repo.MoveAccountTx(ctx, tx, from, to); err != nil {
		return err
	}

	access, err := s.repo.GetActiveAccessTx(ctx, tx, to)
	if err != nil {
		return err
	}
	rev, err := s.repo.AccountCredentialsRevTx(ctx, tx, to)
	if err != nil {
		return err
	}
	rev = max(rev, event.AccessRev)
	if access == nil {
		return s.revokeAccountTx(ctx, tx, to, rev, "account_merged")
	}
	if _, err := s.repo.UpsertAccessProjectionTx(ctx, tx, access, string(event.Type), event.MergedAt); err != nil {
		return err
	}
	if _, err := s.revokeLostDevicesTx(ctx, tx, to, max(rev, access.AccessRev), 0, "account_merged"); err != nil {
		return err
	}
	slog.Info("account keys merged", "from", from, "to", to)
	return s.syncEventTx(ctx, tx, access)
}

// MoveAccountTx переписывает ключи, трафик и расход CDN аккаунта from на to.
func (r *Repository) MoveAccountTx(ctx context.Context, tx pgx.Tx, from, to int64) error {
	for _, q := range []string{
		`UPDATE vpn_device_credentials SET telegram_id = $2, updated_at = now() WHERE telegram_id = $1`,
		`UPDATE vpn_key_traffic SET telegram_id = $2 WHERE telegram_id = $1`,
		`WITH gone AS (DELETE FROM vpn_user_traffic_node WHERE telegram_id = $1 RETURNING *)
		 INSERT INTO vpn_user_traffic_node AS t (
			telegram_id, node_id, uplink, downlink, cdn_uplink, cdn_downlink, reported_at, last_connect_at, last_traffic_at
		 )
		 SELECT $2::bigint, node_id, uplink, downlink, cdn_uplink, cdn_downlink, reported_at, last_connect_at, last_traffic_at FROM gone
		 ON CONFLICT (telegram_id, node_id) DO UPDATE SET
			uplink = t.uplink + EXCLUDED.uplink,
			downlink = t.downlink + EXCLUDED.downlink,
			cdn_uplink = t.cdn_uplink + EXCLUDED.cdn_uplink,
			cdn_downlink = t.cdn_downlink + EXCLUDED.cdn_downlink,
			reported_at = GREATEST(t.reported_at, EXCLUDED.reported_at),
			last_connect_at = GREATEST(t.last_connect_at, EXCLUDED.last_connect_at),
			last_traffic_at = GREATEST(t.last_traffic_at, EXCLUDED.last_traffic_at),
			updated_at = now()`,
		// Накопленное складывается, база растёт на базу второго: израсходованное
		// обоими остаётся израсходованным.
		`WITH gone AS (DELETE FROM vpn_user_cdn_quota WHERE telegram_id = $1 RETURNING *)
		 INSERT INTO vpn_user_cdn_quota AS q (
			telegram_id, node_id, period_key, period_started_at, baseline_bytes, observed_bytes,
			baseline_uplink_bytes, observed_uplink_bytes, limit_bytes, state, exhausted_at, exhausted_reason, revision, last_report_at
		 )
		 SELECT $2::bigint, node_id, period_key, period_started_at, baseline_bytes, observed_bytes,
			baseline_uplink_bytes, observed_uplink_bytes, limit_bytes, state, exhausted_at, exhausted_reason, revision, last_report_at FROM gone
		 ON CONFLICT (telegram_id, node_id) DO UPDATE SET
			baseline_bytes = q.baseline_bytes + EXCLUDED.baseline_bytes,
			observed_bytes = q.observed_bytes + EXCLUDED.observed_bytes,
			baseline_uplink_bytes = q.baseline_uplink_bytes + EXCLUDED.baseline_uplink_bytes,
			observed_uplink_bytes = q.observed_uplink_bytes + EXCLUDED.observed_uplink_bytes,
			state = CASE WHEN 'exhausted' IN (q.state, EXCLUDED.state) THEN 'exhausted' ELSE 'active' END,
			exhausted_at = COALESCE(q.exhausted_at, EXCLUDED.exhausted_at),
			exhausted_reason = CASE WHEN q.exhausted_reason <> '' THEN q.exhausted_reason ELSE EXCLUDED.exhausted_reason END,
			revision = GREATEST(q.revision, EXCLUDED.revision) + 1,
			last_report_at = GREATEST(q.last_report_at, EXCLUDED.last_report_at),
			updated_at = now()`,
	} {
		if _, err := tx.Exec(ctx, q, from, to); err != nil {
			return fmt.Errorf("move account keys: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE vpn_user_access SET status = 'none', access_until = NULL, grace_until = NULL, last_event_type = 'subscription.merged',
		       last_event_at = $2, updated_at = now()
		WHERE telegram_id = $1
	`, from, time.Now().UTC()); err != nil {
		return fmt.Errorf("close merged access: %w", err)
	}
	return nil
}
