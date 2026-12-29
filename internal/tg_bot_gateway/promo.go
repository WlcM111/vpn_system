package tg_bot_gateway

import (
	"context"
	"fmt"
	"log"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/promo"
)

// bonusOffer возвращает акцию, которую можно предложить владельцу чата. nil — её
// сейчас нет, свой бонус он уже получил или проверить не удалось: обещать дни,
// не зная условий, нельзя. Начисляет бонус user-subscription.
func (a *App) bonusOffer(ctx context.Context, chatID int64) *promo.Promo {
	if a.pgPool == nil || a.accounts == nil {
		return nil
	}
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	terms, err := promo.Current(queryCtx, a.pgPool)
	if err == nil && terms != nil {
		var id int64
		if id, err = a.accounts.ResolveTelegram(queryCtx, chatID); err == nil {
			var spent bool
			if spent, err = terms.Spent(queryCtx, a.pgPool, id); spent {
				terms = nil
			}
		}
	}
	if err != nil {
		log.Printf("[tg-bot] load purchase bonus failed chat=%d: %v", chatID, err)
		return nil
	}
	return terms
}

// bonusBanner — строка об акции над выбором тарифа; пустая, если её нет.
func bonusBanner(p *promo.Promo) string {
	if p == nil {
		return ""
	}
	text := fmt.Sprintf("🎁 %s: %s %s.", p.Title, p.Offer(), p.Until())
	if p.OncePerAccount {
		text += " Один бонус на аккаунт."
	}
	return text + "\n\n"
}

// bonusLine — что акция добавит к выбранному тарифу.
func bonusLine(p *promo.Promo, plan kafkacontracts.PlanCode) string {
	if p == nil || p.Days(plan) == 0 {
		return ""
	}
	return fmt.Sprintf("🎁 По акции добавим ещё %d дней.\n", p.Days(plan))
}
