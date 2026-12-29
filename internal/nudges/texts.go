package nudges

import (
	"fmt"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

// Message возвращает текст (Markdown) и кнопки. Текст зависит от того,
// пользовался ли человек VPN, поэтому бот собирает его заново перед отправкой.
func Message(f *Facts, now time.Time) (string, []kafkacontracts.TgInlineButton) {
	connect := kafkacontracts.TgInlineButton{Text: "📲 Подключиться", Action: kafkacontracts.TgActionConnect}
	support := kafkacontracts.TgInlineButton{Text: "💬 Написать в поддержку", Action: kafkacontracts.TgActionSupport}
	off := kafkacontracts.TgInlineButton{Text: "🔕 Не присылать подсказки", Action: kafkacontracts.TgActionTipsOff}

	switch f.Kind {
	case NoTraffic:
		return "👋 Похоже, VPN пока не подключён.\n\n" +
				"Если что-то не получилось, это поправимо: откройте инструкцию, выберите своё устройство и нажмите «Подключить». " +
				"А если застряли — напишите нам, разберёмся вместе.",
			[]kafkacontracts.TgInlineButton{{Text: "📲 Открыть инструкцию", Action: kafkacontracts.TgActionConnect}, support, off}

	case TrialDay3:
		if !f.Used() {
			return "💡 *Идёт третий день пробного периода*, а подключения ещё не было.\n\n" +
					"Это займёт пару минут: выберите устройство, установите приложение и нажмите «Подключить» — подписка добавится сама.",
				[]kafkacontracts.TgInlineButton{connect, support, off}
		}
		return "💡 *Подсказка на третий день*\n\n" +
				"Если соединение стало медленным, выберите в приложении другой вариант из списка: в подписке их несколько, " +
				"и новая ссылка не нужна. Если вариант один, обновите подписку в приложении.",
			[]kafkacontracts.TgInlineButton{{Text: "📲 Подключить другое приложение", Action: kafkacontracts.TgActionConnect}, support, off}

	default: // TrialDay5
		return fmt.Sprintf("🎁 *До конца пробного периода — %s*\n\n"+
				"Если House VPN вам подошёл, можно оплатить заранее: оставшиеся пробные дни не сгорят, они прибавятся к подписке. "+
				"А за друга, который оформит платную подписку по вашей ссылке, вы получите бесплатные дни.",
				days(f.AccessUntil.Sub(now))),
			[]kafkacontracts.TgInlineButton{
				{Text: "💳 Выбрать тариф", Action: kafkacontracts.TgActionBuy},
				{Text: "🎁 Пригласить друга", Action: kafkacontracts.TgActionFriends},
				off,
			}
	}
}

// days — «3 дня»: остаток округляется вверх, как в остальных сообщениях бота.
func days(left time.Duration) string {
	n := int((left + dayLength - 1) / dayLength)
	if n < 1 {
		n = 1
	}
	word := "дней"
	switch {
	case n%100 >= 11 && n%100 <= 14:
	case n%10 == 1:
		word = "день"
	case n%10 >= 2 && n%10 <= 4:
		word = "дня"
	}
	return fmt.Sprintf("%d %s", n, word)
}
