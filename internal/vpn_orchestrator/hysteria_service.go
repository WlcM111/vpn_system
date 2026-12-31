package vpn_orchestrator

import "context"

// ============================================================================
// Загрузка Hysteria2-эндпоинтов.
//
// У Hysteria нет inbound'ов: пользователь не регистрируется на узле заранее,
// вместо этого сервер при каждом подключении спрашивает node-agent по HTTP, а
// паролем выступает VLESS-UUID пользователя. Именно поэтому привязка эндпоинта
// к server_key критична: агент ищет UUID только в состоянии СВОЕЙ ноды.
//
// Источник — таблица vpn_hysteria_endpoints.
// ============================================================================

// loadHysteriaEndpoints отдаёт включённые Hysteria-эндпоинты с учётом
// рубильника HYSTERIA_CONFIG_ENABLED (см. loadTransportEndpoints).
func (r *Repository) loadHysteriaEndpoints(ctx context.Context) ([]HysteriaEndpoint, error) {
	if !hysteriaConfigEnabled() {
		return nil, nil
	}
	rows, err := r.ListHysteriaEndpoints(ctx)
	if err != nil {
		return nil, err
	}
	return hysteriaEndpointsForIssue(rows), nil
}

// hysteriaEndpointsForIssue оставляет из строк таблицы только включённые.
// Строка с enabled = FALSE означает «на этом сервере Hysteria выключена».
func hysteriaEndpointsForIssue(rows []HysteriaEndpoint) []HysteriaEndpoint {
	out := make([]HysteriaEndpoint, 0, len(rows))
	for _, e := range rows {
		if e.Enabled {
			out = append(out, e)
		}
	}
	return out
}
