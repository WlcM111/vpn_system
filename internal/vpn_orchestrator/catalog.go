package vpn_orchestrator

import (
	"context"
	"time"
)

// ============================================================================
// Каталог выдачи: пул-айтемы, серверы с их загрузкой и эндпоинты.
//
// Он один на всех, меняется правкой серверов, а нужен каждому обновлению
// подписки. Раньше он читался шестью запросами на каждое обращение, и после
// выкладки, когда приложения обновляются почти одновременно, база делала одну и
// ту же работу сотни раз. Теперь снимок живёт CatalogTTL.
// ============================================================================

type catalog struct {
	items     []PoolItem
	servers   map[string][]ServerLoad
	endpoints transportEndpoints
	loadedAt  time.Time
}

// loadCatalog читает каталог. Любая ошибка возвращается целиком: по неполному
// списку приложения заменили бы рабочие серверы урезанным набором, а узлы
// получили бы урезанные профили.
func loadCatalog(ctx context.Context, repo *Repository) (*catalog, error) {
	c := &catalog{loadedAt: time.Now()}
	var err error
	if c.items, err = repo.ListEnabledPoolItems(ctx); err != nil {
		return nil, err
	}
	if c.servers, err = repo.LoadServersByCountry(ctx); err != nil {
		return nil, err
	}
	if c.endpoints, err = repo.loadTransportEndpoints(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// staleCatalog — во столько раз дольше CatalogTTL живёт снимок, пока его
// обновляет кто-то другой.
const staleCatalog = 4

// catalog возвращает снимок не старше CatalogTTL. Читает его через repo: у
// обработчика с открытой транзакцией второго соединения может не быть.
//
// Снимок обновляет один запрос, остальные берут прежний. Ждать обновления под
// мьютексом нельзя: ждущие держат соединения с базой, и обновляющему соединения
// могло бы не хватить — все стояли бы до истечения времени.
func (s *Service) catalog(ctx context.Context, repo *Repository) (*catalog, error) {
	if s.cfg.CatalogTTL <= 0 {
		return loadCatalog(ctx, repo)
	}
	s.catalogMu.Lock()
	if c := s.cached; c != nil {
		age := time.Since(c.loadedAt)
		if age < s.cfg.CatalogTTL || (s.catalogLoading && age < staleCatalog*s.cfg.CatalogTTL) {
			s.catalogMu.Unlock()
			return c, nil
		}
	}
	s.catalogLoading = true
	s.catalogMu.Unlock()

	c, err := loadCatalog(ctx, repo)

	s.catalogMu.Lock()
	defer s.catalogMu.Unlock()
	s.catalogLoading = false
	if err != nil {
		return nil, err
	}
	s.keepCatalog(c)
	return c, nil
}

// keepCatalog запоминает снимок, если он новее. Мьютекс держит вызывающий.
func (s *Service) keepCatalog(c *catalog) {
	if s.cached == nil || c.loadedAt.After(s.cached.loadedAt) {
		s.cached = c
	}
}

// reloadCatalog читает каталог заново, не дожидаясь конца срока.
func (s *Service) reloadCatalog(ctx context.Context) (*catalog, error) {
	c, err := loadCatalog(ctx, s.repo)
	if err != nil {
		return nil, err
	}
	s.catalogMu.Lock()
	defer s.catalogMu.Unlock()
	s.keepCatalog(c)
	return c, nil
}

// nodeAlive — узел на связи: ждать от него подтверждения имеет смысл.
func (c *catalog) nodeAlive(serverKey string, ttl time.Duration, now time.Time) bool {
	for _, list := range c.servers {
		for _, srv := range list {
			if srv.ServerKey == serverKey {
				return srv.LastHeartbeatAt != nil && now.Sub(*srv.LastHeartbeatAt) <= ttl
			}
		}
	}
	return false
}
