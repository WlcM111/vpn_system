package vpn_orchestrator

import (
	"context"
	"os"
	"strings"
)

// ============================================================================
// Загрузка Reality-эндпоинтов.
//
// Источник — таблица vpn_reality_endpoints. Env-фолбэка нет намеренно: у
// Reality на каждый узел свой публичный ключ и свой адрес, одной парой
// переменных окружения это не описать.
// ============================================================================

// realityConfigEnabled — рубильник транспорта. Выключенный REALITY_CONFIG_ENABLED
// убирает Reality из фида и из желаемого состояния узлов, не трогая таблицу.
//
// По умолчанию включён: таблица пуста до первой записи, и пустой список
// эндпоинтов сам по себе означает «транспорт не настроен».
func realityConfigEnabled() bool {
	v := strings.TrimSpace(os.Getenv("REALITY_CONFIG_ENABLED"))
	if v == "" {
		return true
	}
	return v == "1" || strings.EqualFold(v, "true")
}

// loadRealityEndpoints отдаёт включённые Reality-эндпоинты (см.
// loadTransportEndpoints).
func (r *Repository) loadRealityEndpoints(ctx context.Context) ([]RealityEndpoint, error) {
	if !realityConfigEnabled() {
		return nil, nil
	}
	return r.ListEnabledRealityEndpoints(ctx)
}
