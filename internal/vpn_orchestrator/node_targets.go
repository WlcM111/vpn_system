package vpn_orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// ============================================================================
// Желаемое состояние устройства на узлах.
//
// buildNodeTargets — единственное место, где из учёток и эндпоинтов получается
// состав команды узлу. Им пользуются и отправка команд (syncAccountTx), и сверка
// (reconcile): сверка сравнивает отпечаток желаемого состояния с отпечатком
// последней отправленной команды, поэтому оба обязаны считаться одинаково.
//
// Отпечаток — у устройства, а не у человека: новое устройство не заставляет
// узел заново применять ключи остальных.
// ============================================================================

// transportEndpoints — эндпоинты всех транспортов, по которым строятся профили.
type transportEndpoints struct {
	cdn      []CDNEndpoint
	xhttp    []XHTTPEndpoint
	reality  []RealityEndpoint
	hysteria []HysteriaEndpoint
}

// loadTransportEndpoints читает эндпоинты всех транспортов. Набор одинаков для
// ссылок подписки и для профилей на узлах: разъезд здесь = ссылка есть, а UUID
// на узле не заведён. Ошибка чтения любого возвращается: пропавший из-за сбоя
// транспорт выглядел бы как изменение настроек, и сверка разослала бы всем
// урезанный набор профилей.
func (r *Repository) loadTransportEndpoints(ctx context.Context) (transportEndpoints, error) {
	var out transportEndpoints
	var err error
	if out.cdn, err = r.loadCDNEndpoints(ctx); err != nil {
		return out, err
	}
	if out.xhttp, err = r.loadXHTTPEndpoints(ctx); err != nil {
		return out, err
	}
	if out.reality, err = r.loadRealityEndpoints(ctx); err != nil {
		return out, err
	}
	if out.hysteria, err = r.loadHysteriaEndpoints(ctx); err != nil {
		return out, err
	}
	return out, nil
}

// nodeTarget — что один узел должен держать для одного устройства.
type nodeTarget struct {
	NodeID    string
	ServerKey string
	// ItemKeys — пул-айтемы устройства на этом узле.
	ItemKeys []string
	Profiles []kafkacontracts.VPNNodeUserProfile
	// Hash — отпечаток узла и профилей: меняется, только если узлу
	// действительно нужно применить что-то новое.
	Hash string
}

// buildNodeTargets раскладывает учётки устройства по узлам и строит профили.
// exhausted — узлы, где CDN-квота исчерпана: CDN-профиль туда не попадает.
func (s *Service) buildNodeTargets(access *AccessState, feedItems []FeedItem, endpoints transportEndpoints, exhausted map[string]struct{}) []nodeTarget {
	until := nodeAccessUntil(access)

	index := make(map[string]int, len(feedItems))
	targets := make([]nodeTarget, 0, len(feedItems))
	for _, item := range feedItems {
		nodeID := item.PoolItem.NodeID
		if nodeID == "" {
			continue
		}
		i, ok := index[nodeID]
		if !ok {
			i = len(targets)
			index[nodeID] = i
			targets = append(targets, nodeTarget{NodeID: nodeID})
		}
		base := kafkacontracts.VPNNodeUserProfile{
			ItemKey:     item.PoolItem.ItemKey,
			CountryCode: item.PoolItem.CountryCode,
			Title:       item.PoolItem.Title,
			ProfileType: item.PoolItem.ProfileType,
			InboundTag:  item.Credential.InboundTag,
			Email:       item.Credential.Email,
			VLESSUUID:   item.Credential.VLESSUUID,
			Flow:        item.PoolItem.Flow,
			Level:       item.PoolItem.Level,
			AccessUntil: until,
		}
		_, skipCDN := exhausted[nodeID]
		t := &targets[i]
		t.ServerKey = item.PoolItem.ServerKey
		t.ItemKeys = append(t.ItemKeys, item.PoolItem.ItemKey)
		t.Profiles = append(t.Profiles, s.buildUserProfilesWithHysteria(base, item.PoolItem.ServerKey,
			endpoints.cdn, endpoints.xhttp, endpoints.reality, endpoints.hysteria, skipCDN)...)
	}
	for i := range targets {
		targets[i].Hash = nodeTargetHash(targets[i].NodeID, targets[i].ServerKey, targets[i].Profiles)
	}
	return targets
}

// nodeAccessUntil — до какого момента узел должен пускать пользователя. В
// льготный период доступ держится до grace_until: expires_at к этому моменту
// уже прошёл, и узел, перезапустившись, снял бы ключ раньше времени.
func nodeAccessUntil(access *AccessState) *time.Time {
	if access == nil {
		return nil
	}
	if access.Status == "grace" {
		return access.GraceUntil
	}
	return access.AccessUntil
}

// nodeTargetHash считает отпечаток по тем полям, которые узел применяет.
// Название и страна профиля нужны только человеку: их правка не должна
// заново рассылать ключи. Порядок профилей не важен.
func nodeTargetHash(nodeID, serverKey string, profiles []kafkacontracts.VPNNodeUserProfile) string {
	lines := make([]string, 0, len(profiles))
	for _, p := range profiles {
		until := int64(0)
		if p.AccessUntil != nil {
			until = p.AccessUntil.UTC().Unix()
		}
		lines = append(lines, fmt.Sprintf("%q %q %q %q %q %q %d %t %d",
			p.ItemKey, p.InboundTag, p.Email, p.VLESSUUID, p.Flow, p.Protocol, p.Level, p.Optional, until))
	}
	sort.Strings(lines)
	sum := sha256.Sum256([]byte(fmt.Sprintf("%q %q\n%s", nodeID, serverKey, strings.Join(lines, "\n"))))
	return hex.EncodeToString(sum[:16])
}
