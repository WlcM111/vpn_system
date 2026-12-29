package vpn_orchestrator

import (
	"context"
	"sort"
	"strings"
)

// ============================================================================
// Сборка строк подписки.
//
// ГРУППИРОВКА ПО СЕРВЕРАМ. Строки идут блоками: по каждому выделенному серверу
// — ссылки его эндпоинтов в постоянном порядке Reality → XHTTP → Hysteria2 →
// CDN, затем следующий сервер. Какие ссылки есть у сервера, определяют только
// его эндпоинты в БД (vpn_reality_endpoints, vpn_xhttp_endpoints,
// vpn_hysteria_endpoints, vpn_cdn_endpoints); отдельной «основной» ссылки из
// полей сервера нет. CDN идёт последним: это запасной путь «если обычные
// ссылки не работают».
//
// UUID. Учётка выписывается на пару (пользователь, item_key), то есть на каждом
// сервере у пользователя СВОЙ UUID (см. Repository.EnsureCredentialsForItemsTx).
// Поэтому ссылка любого транспорта строится с UUID того самого FeedItem, чей
// сервер выбрал эндпоинт.
// ============================================================================

// buildGroupedFeedLines собирает все строки подписки пользователя.
func (s *Service) buildGroupedFeedLines(ctx context.Context, feedItems []FeedItem) ([]string, map[string]struct{}) {
	lines, cdnServers, _ := s.buildGroupedFeedLinesForClient(ctx, feedItems, clientFamilyHapp)
	return lines, cdnServers
}

// buildGroupedFeedLinesForClient собирает строки подписки под конкретное
// семейство клиента (формат fragment / fm / fragmentPackets) и возвращает
// рекомендуемую базовую конфигурацию фрагментации для заголовков подписки.
func (s *Service) buildGroupedFeedLinesForClient(
	ctx context.Context,
	feedItems []FeedItem,
	family clientFamily,
) ([]string, map[string]struct{}, FragmentConfig) {
	return s.buildGroupedFeedLinesWithEndpointsForClient(
		feedItems,
		s.loadCDNEndpoints(ctx),
		s.loadXHTTPEndpoints(ctx),
		s.loadHysteriaEndpoints(ctx),
		s.loadRealityEndpoints(ctx),
		family,
	)
}

// buildGroupedFeedLinesWithEndpoints — та же сборка, но эндпоинты передаются
// готовыми.
func (s *Service) buildGroupedFeedLinesWithEndpoints(
	feedItems []FeedItem,
	cdnEndpoints []CDNEndpoint,
	xhttpEndpoints []XHTTPEndpoint,
	hysteriaEndpoints []HysteriaEndpoint,
	realityEndpoints []RealityEndpoint,
) ([]string, map[string]struct{}) {
	lines, cdnServers, _ := s.buildGroupedFeedLinesWithEndpointsForClient(
		feedItems,
		cdnEndpoints,
		xhttpEndpoints,
		hysteriaEndpoints,
		realityEndpoints,
		clientFamilyHapp,
	)
	return lines, cdnServers
}

type orderedFeedLink struct {
	sortOrder int
	tieRank   int
	url       string
}

func (s *Service) buildGroupedFeedLinesWithEndpointsForClient(
	feedItems []FeedItem,
	cdnEndpoints []CDNEndpoint,
	xhttpEndpoints []XHTTPEndpoint,
	hysteriaEndpoints []HysteriaEndpoint,
	realityEndpoints []RealityEndpoint,
	family clientFamily,
) ([]string, map[string]struct{}, FragmentConfig) {
	cdnServers := make(map[string]struct{}, len(feedItems))
	var defaultFrag FragmentConfig
	if len(feedItems) == 0 {
		return nil, cdnServers, defaultFrag
	}

	lines := make([]string, 0, len(feedItems)*5)
	seenServers := make(map[string]struct{}, len(feedItems))

	for _, item := range feedItems {
		serverKey := item.PoolItem.ServerKey
		userUUID := strings.TrimSpace(item.Credential.VLESSUUID)
		if serverKey == "" || userUUID == "" {
			continue
		}
		// Один и тот же сервер может стоять за несколькими пул-айтемами:
		// ссылки сервера добавляем только один раз.
		if _, dup := seenServers[serverKey]; dup {
			continue
		}
		seenServers[serverKey] = struct{}{}

		entries := make([]orderedFeedLink, 0, 4)

		for _, endpoint := range selectRealityEndpointsForServer(realityEndpoints, serverKey) {
			if rawURL := BuildRealityVLESSURLForClient(endpoint, userUUID, family); rawURL != "" {
				entries = append(entries, orderedFeedLink{
					sortOrder: endpoint.SortOrder,
					tieRank:   1,
					url:       rawURL,
				})
				if !defaultFrag.Enabled() {
					cand := FragmentConfig{
						Length:   endpoint.FragmentLength,
						Interval: endpoint.FragmentInterval,
						Packets:  endpoint.FragmentPackets,
					}
					if cand.Enabled() {
						defaultFrag = cand
					}
				}
			}
		}
		if endpoint, ok := selectXHTTPForServer(xhttpEndpoints, serverKey); ok {
			if rawURL := BuildXHTTPVLESSURLForClient(endpoint, userUUID, family); rawURL != "" {
				entries = append(entries, orderedFeedLink{
					sortOrder: endpoint.SortOrder,
					tieRank:   2,
					url:       rawURL,
				})
				cand := FragmentConfig{
					Length:   endpoint.FragmentLength,
					Interval: endpoint.FragmentInterval,
					Packets:  endpoint.FragmentPackets,
				}
				if cand.Enabled() {
					// Для заголовков Incy предпочитаем параметры XHTTP-профиля,
					// если они заданы (оптимальный диапазон 10-30,5-10,tlshello).
					defaultFrag = cand
				}
			}
		}
		if endpoint, ok := selectHysteriaForServer(hysteriaEndpoints, serverKey); ok {
			if rawURL := BuildHysteriaURLForClient(endpoint, userUUID, family); rawURL != "" {
				entries = append(entries, orderedFeedLink{
					sortOrder: endpoint.SortOrder,
					tieRank:   3,
					url:       rawURL,
				})
			}
		}

		// Сортируем по sort_order только когда он явно задан (> 0) для всех
		// присутствующих основных транспортов сервера — в существующих тестах
		// с нулевым sort_order сохраняется исходный порядок Reality → XHTTP → Hysteria2.
		if len(entries) > 1 {
			allPositive := true
			for _, e := range entries {
				if e.sortOrder <= 0 {
					allPositive = false
					break
				}
			}
			if allPositive {
				sort.SliceStable(entries, func(i, j int) bool {
					if entries[i].sortOrder != entries[j].sortOrder {
						return entries[i].sortOrder < entries[j].sortOrder
					}
					return entries[i].tieRank < entries[j].tieRank
				})
			}
		}

		for _, e := range entries {
			lines = append(lines, e.url)
		}

		if endpoint, ok := selectCDNForServer(cdnEndpoints, serverKey); ok {
			if rawURL := BuildCDNVLESSURLFromEndpoint(endpoint, userUUID); rawURL != "" {
				lines = append(lines, rawURL)
				// Узел засчитывается ровно там, где ссылка добавлена в фид.
				// Пустой URL (невалидный эндпоинт) узел не засчитывает.
				cdnServers[serverKey] = struct{}{}
			}
		}
	}

	return lines, cdnServers, defaultFrag
}
