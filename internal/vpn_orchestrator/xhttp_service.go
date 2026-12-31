package vpn_orchestrator

import "context"

// ============================================================================
// Загрузка XHTTP-эндпоинтов (VLESS + XHTTP + TLS).
//
// Источник — таблица vpn_xhttp_endpoints. Эндпоинт ОБЯЗАН быть привязан к
// server_key (см. selectXHTTPForServer): UUID пользователя у каждого сервера
// свой.
// ============================================================================

// loadXHTTPEndpoints отдаёт включённые XHTTP-эндпоинты с учётом рубильника
// XHTTP_CONFIG_ENABLED (см. loadTransportEndpoints).
func (r *Repository) loadXHTTPEndpoints(ctx context.Context) ([]XHTTPEndpoint, error) {
	if !xhttpConfigEnabled() {
		return nil, nil
	}
	return r.ListEnabledXHTTPEndpoints(ctx)
}
