package user_subscription

import (
	"testing"
	"time"
)

func TestDecideReminderStage(t *testing.T) {
	now := time.Date(2027, 1, 14, 13, 45, 0, 0, time.UTC)
	const day = 24 * time.Hour
	candidate := func(status string, left time.Duration, last reminderStage, anchorShift time.Duration) reminderCandidate {
		c := reminderCandidate{TelegramID: 1, Status: status, ExpiresAt: now.Add(left), LastReminderStage: string(last)}
		if last != stageNone {
			c.ReminderAnchorSet = true
			c.ReminderAnchorAt = c.ExpiresAt.Add(anchorShift)
		}
		return c
	}
	tests := []struct {
		name string
		c    reminderCandidate
		want reminderStage
	}{
		{"пробный: до конца 3 дня — рано", candidate("trial", 3*day, stageNone, 0), stageNone},
		{"пробный: последний день", candidate("trial", 20*time.Hour, stageNone, 0), stageD1},
		{"пробный: последний день, уже писали", candidate("trial", 20*time.Hour, stageD1, 0), stageNone},
		{"пробный: закончился", candidate("trial", -time.Minute, stageD1, 0), stageExpired},
		{"пробный: закончился, уже писали", candidate("trial", -time.Minute, stageExpired, 0), stageNone},
		{"подписка: 8 дней — рано", candidate("active", 8*day, stageNone, 0), stageNone},
		{"подписка: 7 дней", candidate("active", 7*day, stageNone, 0), stageD7},
		{"подписка: 3 дня после вехи 7", candidate("active", 3*day, stageD7, 0), stageD3},
		{"подписка: 1 день после вехи 3", candidate("active", day, stageD3, 0), stageD1},
		{"подписка: закончилась", candidate("active", -time.Hour, stageD1, 0), stageExpired},
		{"подписка продлена: прошлая веха не считается", candidate("active", -time.Hour, stageExpired, -30*day), stageExpired},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := decideReminderStage(tt.c, now); got != tt.want {
				t.Fatalf("веха %q, ожидалась %q", got, tt.want)
			}
		})
	}
}
