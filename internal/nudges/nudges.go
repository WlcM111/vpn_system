// Package nudges — одноразовые сообщения бота: помощь, если через час после
// первой выдачи доступа не было трафика, и две подсказки пробного периода.
//
// Пакет используют два сервиса. user-subscription-service планирует сообщение в
// одной транзакции с выдачей доступа и в срок ставит его в очередь. Бот перед
// самой отправкой перехватывает строку и ещё раз проверяет условия: между
// очередью и отправкой мог появиться трафик или пройти оплата. Условия общие
// (Decide), поэтому решения двух сервисов не расходятся.
package nudges

import (
	"time"
)

// Kind — повод сообщения.
type Kind string

const (
	NoTraffic Kind = "no_traffic"
	TrialDay3 Kind = "trial_day3"
	TrialDay5 Kind = "trial_day5"
)

const (
	// Помощь с подключением: через час после первой выдачи доступа. Если
	// данных о трафике всё это время не хватает, через 6 часов она уже не нужна.
	noTrafficDelay  = time.Hour
	noTrafficWindow = 6 * time.Hour

	// День 1 начинается в момент активации пробного периода, поэтому 3-й день —
	// это 48 часов, 5-й — 96. Каждая подсказка актуальна до конца своего дня.
	day3Delay = 48 * time.Hour
	day5Delay = 96 * time.Hour
	dayLength = 24 * time.Hour

	// telemetryFreshness — отчёт узла старше этого срока не описывает
	// текущее состояние. Узел отчитывается раз в минуту.
	telemetryFreshness = 5 * time.Minute
	// afterReset — сколько наблюдать после перезапуска Xray: его счётчики
	// начались заново, и ноль до истечения часа ничего не доказывает.
	afterReset = time.Hour
	// recheckDelay — через сколько вернуться к отложенному сообщению.
	recheckDelay = 2 * time.Minute
)

// Schedule — срок и окно актуальности сообщения относительно начала отсчёта.
func Schedule(kind Kind, anchor time.Time) (due, expires time.Time) {
	switch kind {
	case TrialDay3:
		return anchor.Add(day3Delay), anchor.Add(day3Delay + dayLength)
	case TrialDay5:
		return anchor.Add(day5Delay), anchor.Add(day5Delay + dayLength)
	default:
		return anchor.Add(noTrafficDelay), anchor.Add(noTrafficWindow)
	}
}

// Node — что известно об узле, на котором у аккаунта есть включённый ключ.
type Node struct {
	// ReportedAt — когда узел снял показания (время узла, а не доставки).
	// Нулевое — отчёта по этому пользователю не было.
	ReportedAt time.Time
	// XrayStartedAt — когда перезапускался Xray. Нулевое — узел не сообщает.
	XrayStartedAt time.Time
	// UntrackedHysteria — на узле есть отдельный сервер Hysteria2, а агент ещё
	// не сообщает о подключениях к нему: такой трафик был бы не виден.
	UntrackedHysteria bool
}

// Facts — состояние аккаунта на момент решения.
type Facts struct {
	Kind      Kind
	AnchorAt  time.Time
	DueAt     time.Time
	ExpiresAt time.Time

	TelegramID  int64
	BotBlocked  bool
	TipsEnabled bool
	Merged      bool

	Status      string // none | trial | active | grace | expired
	AccessUntil time.Time

	// TrafficBytes — трафик по всем узлам и профилям с момента первой выдачи,
	// включая CDN и другие профили вне квоты.
	TrafficBytes int64
	// Connected — было подключение к отдельному серверу Hysteria2.
	Connected bool
	// NoDevice — подписку не добавили ни в одно приложение: подключиться
	// человек ещё не мог, и отчёты узлов для вывода не нужны.
	NoDevice bool
	Nodes    []Node
}

// Used — человек уже пользовался VPN.
func (f *Facts) Used() bool { return f.TrafficBytes > 0 || f.Connected }

// Action — что делать с сообщением.
type Action int

const (
	Send Action = iota
	Wait
	Skip
)

// Decision — решение и его причина (она сохраняется в user_nudges.reason).
type Decision struct {
	Action Action
	Reason string
	Delay  time.Duration
}

func skip(reason string) Decision { return Decision{Action: Skip, Reason: reason} }
func wait(reason string, d time.Duration) Decision {
	return Decision{Action: Wait, Reason: reason, Delay: d}
}

// Decide решает судьбу сообщения. Отсутствие данных никогда не считается
// отсутствием трафика: сообщение откладывается, а когда окно закончится —
// отменяется.
func Decide(f *Facts, now time.Time) Decision {
	if now.Before(f.DueAt) {
		return wait("not_due", f.DueAt.Sub(now))
	}
	if !now.Before(f.ExpiresAt) {
		return skip("window_passed")
	}
	switch {
	case f.Merged:
		return skip("account_merged")
	case f.TelegramID == 0:
		return skip("no_telegram")
	case f.BotBlocked:
		return skip("bot_blocked")
	case !f.TipsEnabled:
		return skip("tips_disabled")
	}

	active := f.AccessUntil.After(now) && (f.Status == "trial" || f.Status == "active" || f.Status == "grace")
	if f.Kind != NoTraffic {
		// Подсказки — только действующему пробному периоду: после оплаты,
		// окончания или отзыва доступа они неуместны.
		switch {
		case !active:
			return skip("no_access")
		case f.Status != "trial":
			return skip("paid")
		}
		return Decision{Action: Send}
	}

	if !active {
		return skip("no_access")
	}
	if f.Used() {
		return skip("has_traffic")
	}
	if f.NoDevice {
		return Decision{Action: Send}
	}
	if len(f.Nodes) == 0 {
		return wait("no_keys_on_nodes", recheckDelay)
	}
	for _, n := range f.Nodes {
		if n.UntrackedHysteria {
			return wait("hysteria_not_reported", recheckDelay)
		}
		// Отчёт должен быть и свежим, и снятым после срока: иначе он ничего не
		// говорит о последних минутах часа.
		if n.ReportedAt.IsZero() || n.ReportedAt.Before(f.DueAt) || now.Sub(n.ReportedAt) > telemetryFreshness {
			return wait("telemetry_stale", recheckDelay)
		}
		if n.XrayStartedAt.IsZero() {
			return wait("xray_start_unknown", recheckDelay)
		}
		if n.XrayStartedAt.After(f.AnchorAt) {
			if left := n.XrayStartedAt.Add(afterReset).Sub(now); left > 0 {
				return wait("counters_reset", min(left, recheckDelay))
			}
		}
	}
	return Decision{Action: Send}
}
