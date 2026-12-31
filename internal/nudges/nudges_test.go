package nudges

import (
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2027, 1, 5, 10, 30, 0, 0, time.UTC)

// facts — действующий триал, один узел с полным и свежим отчётом на момент now.
func facts(kind Kind, now time.Time) *Facts {
	due, expires := Schedule(kind, t0)
	return &Facts{
		Kind: kind, AnchorAt: t0, DueAt: due, ExpiresAt: expires,
		TelegramID: 1, TipsEnabled: true, Status: "trial", AccessUntil: t0.Add(7 * 24 * time.Hour),
		Nodes: []Node{{ReportedAt: now, XrayStartedAt: t0.Add(-time.Hour)}},
	}
}

func TestDecideBoundaries(t *testing.T) {
	for _, c := range []struct {
		kind Kind
		at   time.Duration
		want Action
	}{
		{NoTraffic, time.Hour - time.Nanosecond, Wait},
		{NoTraffic, time.Hour, Send},
		{NoTraffic, 6*time.Hour - time.Nanosecond, Send},
		{NoTraffic, 6 * time.Hour, Skip},
		{TrialDay3, 48*time.Hour - time.Nanosecond, Wait},
		{TrialDay3, 48 * time.Hour, Send},
		{TrialDay3, 72*time.Hour - time.Nanosecond, Send},
		{TrialDay3, 72 * time.Hour, Skip},
		{TrialDay5, 96*time.Hour - time.Nanosecond, Wait},
		{TrialDay5, 96 * time.Hour, Send},
		{TrialDay5, 120 * time.Hour, Skip},
	} {
		now := t0.Add(c.at)
		if d := Decide(facts(c.kind, now), now); d.Action != c.want {
			t.Errorf("%s at %s: %v (%s), want %v", c.kind, c.at, d.Action, d.Reason, c.want)
		}
	}
}

func TestDecideNoTraffic(t *testing.T) {
	now := t0.Add(70 * time.Minute)
	for _, c := range []struct {
		name   string
		change func(*Facts)
		want   Action
		reason string
	}{
		{"ready", func(*Facts) {}, Send, ""},
		{"traffic", func(f *Facts) { f.TrafficBytes = 1 }, Skip, "has_traffic"},
		{"hysteria connection", func(f *Facts) { f.Connected = true }, Skip, "has_traffic"},
		{"no telegram", func(f *Facts) { f.TelegramID = 0 }, Skip, "no_telegram"},
		{"blocked", func(f *Facts) { f.BotBlocked = true }, Skip, "bot_blocked"},
		{"tips off", func(f *Facts) { f.TipsEnabled = false }, Skip, "tips_disabled"},
		{"merged", func(f *Facts) { f.Merged = true }, Skip, "account_merged"},
		{"access ended", func(f *Facts) { f.AccessUntil = now }, Skip, "no_access"},
		{"access revoked", func(f *Facts) { f.Status = "expired" }, Skip, "no_access"},
		{"paid access still needs help", func(f *Facts) { f.Status = "active" }, Send, ""},
		{"grace", func(f *Facts) { f.Status = "grace" }, Send, ""},
		{"no nodes yet", func(f *Facts) { f.Nodes = nil }, Wait, "no_keys_on_nodes"},
		{"never added to an app", func(f *Facts) { f.Nodes, f.NoDevice = nil, true }, Send, ""},
		{"never reported", func(f *Facts) { f.Nodes[0].ReportedAt = time.Time{} }, Wait, "telemetry_stale"},
		{"reported before the hour", func(f *Facts) { f.Nodes[0].ReportedAt = f.DueAt.Add(-time.Second) }, Wait, "telemetry_stale"},
		{"stale", func(f *Facts) { f.Nodes[0].ReportedAt = now.Add(-telemetryFreshness - time.Second) }, Wait, "telemetry_stale"},
		{"one node of two is silent", func(f *Facts) { f.Nodes = append(f.Nodes, Node{}) }, Wait, "telemetry_stale"},
		{"xray start unknown", func(f *Facts) { f.Nodes[0].XrayStartedAt = time.Time{} }, Wait, "xray_start_unknown"},
		{"counters reset", func(f *Facts) { f.Nodes[0].XrayStartedAt = now.Add(-30 * time.Minute) }, Wait, "counters_reset"},
		{"an hour after the reset", func(f *Facts) { f.Nodes[0].XrayStartedAt = now.Add(-time.Hour) }, Send, ""},
		{"old agent with hysteria", func(f *Facts) { f.Nodes[0].UntrackedHysteria = true }, Wait, "hysteria_not_reported"},
	} {
		f := facts(NoTraffic, now)
		c.change(f)
		if d := Decide(f, now); d.Action != c.want || d.Reason != c.reason {
			t.Errorf("%s: %v %q, want %v %q", c.name, d.Action, d.Reason, c.want, c.reason)
		}
	}
}

func TestDecideTrialTips(t *testing.T) {
	now := t0.Add(50 * time.Hour)
	for _, c := range []struct {
		name   string
		change func(*Facts)
		want   Action
		reason string
	}{
		{"trial", func(*Facts) {}, Send, ""},
		{"telemetry is not needed", func(f *Facts) { f.Nodes = nil }, Send, ""},
		{"paid", func(f *Facts) { f.Status = "active" }, Skip, "paid"},
		{"expired", func(f *Facts) { f.Status = "expired" }, Skip, "no_access"},
		{"revoked early", func(f *Facts) { f.AccessUntil = now.Add(-time.Minute) }, Skip, "no_access"},
	} {
		f := facts(TrialDay3, now)
		c.change(f)
		if d := Decide(f, now); d.Action != c.want || d.Reason != c.reason {
			t.Errorf("%s: %v %q, want %v %q", c.name, d.Action, d.Reason, c.want, c.reason)
		}
	}
}

func TestMessagesFitTheState(t *testing.T) {
	now := t0.Add(96 * time.Hour)
	for _, kind := range []Kind{NoTraffic, TrialDay3, TrialDay5} {
		for _, used := range []int64{0, 1} {
			f := facts(kind, now)
			f.TrafficBytes = used
			text, buttons := Message(f, now)
			if text == "" || len(buttons) != 3 || buttons[2].Action != "tips_off" {
				t.Errorf("%s used=%d: %q %v", kind, used, text, buttons)
			}
			// Непарная разметка сделала бы сообщение неотправляемым.
			if strings.Count(text, "*")%2 != 0 || strings.ContainsAny(text, "_`[") {
				t.Errorf("%s: markdown %q", kind, text)
			}
		}
	}
	f := facts(TrialDay3, now)
	unused, _ := Message(f, now)
	f.TrafficBytes = 5
	used, _ := Message(f, now)
	if unused == used {
		t.Error("day 3 tip ignores whether the VPN was used")
	}
}

func TestDaysWording(t *testing.T) {
	for left, want := range map[time.Duration]string{
		0: "1 день", time.Hour: "1 день", 24 * time.Hour: "1 день", 25 * time.Hour: "2 дня",
		72 * time.Hour: "3 дня", 5 * 24 * time.Hour: "5 дней", 11 * 24 * time.Hour: "11 дней", 21 * 24 * time.Hour: "21 день",
	} {
		if got := days(left); got != want {
			t.Errorf("%s: %s, want %s", left, got, want)
		}
	}
}
