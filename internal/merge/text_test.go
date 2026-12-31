package merge

import (
	"testing"
	"time"

	"vpn-platform/internal/accounts"
)

const day = 24 * time.Hour

func TestAddedDaysAreRounded(t *testing.T) {
	for added, want := range map[time.Duration]int{
		0: 0, 11 * time.Hour: 0, 13 * time.Hour: 1, 7*day - time.Minute: 7, 6*day + 2*time.Hour: 6, 30 * day: 30,
	} {
		if got := (&accounts.Merged{Added: added}).AddedDays(); got != want {
			t.Errorf("%v: %d дней, нужно %d", added, got, want)
		}
	}
}

func TestMergeMessage(t *testing.T) {
	until := time.Date(2027, 2, 6, 10, 0, 0, 0, time.UTC)
	const title = "🔗 Telegram и почта теперь в одном аккаунте House VPN.\n"
	for name, c := range map[string]struct {
		in   accounts.Merged
		want string
	}{
		"подписки не было": {accounts.Merged{}, title},
		"дни сложились": {
			accounts.Merged{Until: &until, Added: 7*day - time.Minute},
			title + "\nПодписка действует до 06.02.2027. Дни второго аккаунта (7) прибавлены.",
		},
		"второй пробный период": {
			accounts.Merged{Until: &until, TrialDropped: 6 * day},
			title + "\nПодписка действует до 06.02.2027.\nПробный период даётся один раз, поэтому его дни не сложились.",
		},
		"не хватило мест": {
			accounts.Merged{Until: &until, Displaced: []string{"iPhone 15 · A1B2", "Pixel 9 · C3D4"}, Refresh: true},
			title + "\nПодписка действует до 06.02.2027." +
				"\n\nУстройств больше, чем мест. Без доступа остались:\n• iPhone 15 · A1B2\n• Pixel 9 · C3D4" +
				"\n\nОбновите подписку House VPN в приложениях на всех своих устройствах.",
		},
	} {
		if got := Text(&c.in); got != c.want {
			t.Errorf("%s:\n%q\nнужно\n%q", name, got, c.want)
		}
	}
}
