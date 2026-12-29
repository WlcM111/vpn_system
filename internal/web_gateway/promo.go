package web_gateway

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"vpn-platform/internal/promo"
)

// promoCheck — как быстро сайт замечает, что акция началась, изменилась или
// закончилась.
const promoCheck = 15 * time.Second

// WatchPromo следит за акцией (purchase_bonuses): её включают и выключают без
// перезапуска сайта. Блокирующий вызов.
func (a *App) WatchPromo(ctx context.Context) {
	ticker := time.NewTicker(promoCheck)
	defer ticker.Stop()
	for {
		if err := a.refreshPromo(ctx); err != nil && ctx.Err() == nil {
			slog.Error("web: check the promo failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// refreshPromo собирает страницы заново, если условия акции поменялись. При
// ошибке остаются прежние.
func (a *App) refreshPromo(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	now, err := promo.Current(ctx, a.pool)
	if err != nil {
		return err
	}
	view := newPromoView(now)
	if reflect.DeepEqual(view, newPromoView(a.promo.Load())) {
		return nil
	}
	if err := a.pages.show(view); err != nil {
		return fmt.Errorf("render pages: %w", err)
	}
	a.promo.Store(now)
	if now == nil {
		slog.Info("web: the promo is over")
	} else {
		slog.Info("web: the promo is shown", "campaign", now.Campaign, "ends_at", now.EndsAt)
	}
	return nil
}
