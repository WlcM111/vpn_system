package vpn_orchestrator

import (
	"testing"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
)

func TestNodeTargetHash(t *testing.T) {
	until := time.Date(2027, 1, 14, 13, 32, 0, 0, time.UTC)
	base := func() []kafkacontracts.VPNNodeUserProfile {
		return []kafkacontracts.VPNNodeUserProfile{
			{ItemKey: "cas-main", CountryCode: "CAS", Title: "США", InboundTag: "vless-reality-in", Email: "tg-1", VLESSUUID: "u1", Flow: "xtls-rprx-vision", AccessUntil: &until},
			{ItemKey: "cas-main", CountryCode: "CAS", Title: "США", InboundTag: "hysteria-in", Email: "tg-1", VLESSUUID: "u1", Protocol: "hysteria", Optional: true, AccessUntil: &until},
		}
	}
	want := nodeTargetHash("n1", "s1", base())
	if want == "" {
		t.Fatal("пустой отпечаток означает «ещё не отправляли»")
	}

	same := map[string]func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile{
		"другой порядок профилей": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			return []kafkacontracts.VPNNodeUserProfile{p[1], p[0]}
		},
		"новое название и страна": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			p[0].Title, p[0].CountryCode = "🇺🇸 США", "US"
			return p
		},
		"срок с микросекундами": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			u := until.Add(123456 * time.Microsecond)
			p[0].AccessUntil = &u
			return p
		},
	}
	for name, change := range same {
		if got := nodeTargetHash("n1", "s1", change(base())); got != want {
			t.Errorf("%s: отпечаток изменился", name)
		}
	}

	different := map[string]func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile{
		"другой ключ": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			p[0].VLESSUUID = "u2"
			return p
		},
		"другой инбаунд": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			p[0].InboundTag = "x"
			return p
		},
		"другой flow": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			p[0].Flow = ""
			return p
		},
		"другой срок": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			u := until.Add(30 * 24 * time.Hour)
			p[0].AccessUntil = &u
			return p
		},
		"срока нет": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile {
			p[0].AccessUntil = nil
			return p
		},
		"профилем меньше": func(p []kafkacontracts.VPNNodeUserProfile) []kafkacontracts.VPNNodeUserProfile { return p[:1] },
	}
	for name, change := range different {
		if got := nodeTargetHash("n1", "s1", change(base())); got == want {
			t.Errorf("%s: отпечаток не изменился", name)
		}
	}
	if nodeTargetHash("n2", "s1", base()) == want || nodeTargetHash("n1", "s2", base()) == want {
		t.Error("переезд на другой узел или сервер не изменил отпечаток")
	}
}

func TestNodeAccessUntil(t *testing.T) {
	expires := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	grace := expires.Add(72 * time.Hour)
	for _, status := range []string{"trial", "active"} {
		if got := nodeAccessUntil(&AccessState{Status: status, AccessUntil: &expires, GraceUntil: &grace}); got == nil || !got.Equal(expires) {
			t.Errorf("%s: %v, ожидалось %v", status, got, expires)
		}
	}
	if got := nodeAccessUntil(&AccessState{Status: "grace", AccessUntil: &expires, GraceUntil: &grace}); got == nil || !got.Equal(grace) {
		t.Errorf("grace: %v, ожидалось %v", got, grace)
	}
	if got := nodeAccessUntil(nil); got != nil {
		t.Errorf("без доступа: %v", got)
	}
}

func TestConfirmed(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time { v := now.Add(d); return &v }
	tests := []struct {
		name string
		c    credentialSyncState
		want bool
	}{
		{"подтверждено после отправки", credentialSyncState{LastSentAt: at(-2 * time.Minute), LastSyncedAt: at(-time.Minute), LastSyncedRev: 5}, true},
		{"подтверждена прошлая отправка", credentialSyncState{LastSentAt: at(-time.Minute), LastSyncedAt: at(-2 * time.Minute), LastSyncedRev: 5}, false},
		{"подтверждена прошлая ревизия", credentialSyncState{LastSentAt: at(-2 * time.Minute), LastSyncedAt: at(-time.Minute), LastSyncedRev: 4}, false},
		{"не подтверждено ни разу", credentialSyncState{LastSentAt: at(-2 * time.Minute)}, false},
		{"отправка до появления отметки", credentialSyncState{LastSyncedAt: at(-time.Minute), LastSyncedRev: 5}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := confirmed([]*credentialSyncState{&tt.c}, 5); got != tt.want {
				t.Fatalf("confirmed = %v, ожидалось %v", got, tt.want)
			}
		})
	}
	if confirmedBefore(nil, 5, now) {
		t.Fatal("нет учёток — нечему быть подтверждённым")
	}
}

func TestAgentKeepsConnections(t *testing.T) {
	for version, want := range map[string]bool{
		"": false, "vpn-node-agent/1.1.0": false, "vpn-node-agent/0.9": false, "agent": false,
		"vpn-node-agent/1.2.0": true, "vpn-node-agent/1.10.3": true, "vpn-node-agent/2.0.0": true,
	} {
		if got := (nodeReport{AgentVersion: version}).keepsConnections(); got != want {
			t.Errorf("%q: %v, ожидалось %v", version, got, want)
		}
	}
}

func TestTrackShortage(t *testing.T) {
	r := newReconciler(&Service{}, ReconcileConfig{RefreshInterval: 24 * time.Hour})
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	step := func(applied int, after time.Duration) (bool, bool) {
		now = now.Add(after)
		return r.trackShortage("n1", 300, applied, now)
	}

	if resend, _ := step(300, 0); resend {
		t.Fatal("всё на месте, а узел отправлен заново")
	}
	if resend, _ := step(306, 0); resend {
		t.Fatal("профилей больше ожидаемого — это не недостача")
	}
	if resend, _ := step(200, 0); resend {
		t.Fatal("небольшая недостача: первый проход только замечает")
	}
	if resend, major := step(200, 10*time.Minute); !resend || major {
		t.Fatalf("второй проход подряд: resend=%v major=%v", resend, major)
	}
	// Не помогло: повторы через час, потом раз в два часа — не каждый проход.
	attempts := 0
	for i := 0; i < 24*6; i++ {
		if resend, _ := step(200, 10*time.Minute); resend {
			attempts++
		}
	}
	if attempts != 12 { // через 1, 3, 5, … 23 часа
		t.Fatalf("повторов за сутки %d, ожидалось 12", attempts)
	}
	if resend, _ := step(300, 10*time.Minute); resend || len(r.shortages) != 0 {
		t.Fatal("недостача устранена, но узел всё ещё на учёте")
	}
	// Потеря больше половины — сразу.
	if resend, major := step(0, 10*time.Minute); !resend || !major {
		t.Fatalf("узел пуст: resend=%v major=%v", resend, major)
	}
}

func TestRefreshLimitCoversEveryoneWithinInterval(t *testing.T) {
	r := newReconciler(&Service{}, ReconcileConfig{Interval: 10 * time.Minute, RefreshInterval: 24 * time.Hour})
	for _, users := range []int{0, 1, 50, 442, 5000} {
		limit := r.refreshLimit(users)
		if perDay := limit * 24 * 6; perDay < users {
			t.Errorf("%d человек: лимит %d за проход — за сутки только %d", users, limit, perDay)
		}
		if limit > users/50+2 {
			t.Errorf("%d человек: лимит %d за проход — слишком много сразу", users, limit)
		}
	}
}

func TestReconcileConfigDefaults(t *testing.T) {
	c := ReconcileConfig{}.withDefaults()
	if c.Interval != 10*time.Minute || c.BatchSize != 200 || c.RefreshInterval != 24*time.Hour || c.Pace != time.Second {
		t.Fatalf("значения по умолчанию: %+v", c)
	}
	custom := ReconcileConfig{Interval: time.Minute, BatchSize: 5, RefreshInterval: time.Hour, Pace: time.Millisecond}
	if got := custom.withDefaults(); got != custom {
		t.Fatalf("заданные значения изменены: %+v", got)
	}
}
