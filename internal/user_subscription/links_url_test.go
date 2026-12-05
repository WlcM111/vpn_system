package user_subscription

import "testing"

func TestFormatSubscriptionURLForClient(t *testing.T) {
	const base = "https://sub.race-src.com/sub/abc123"

	tests := []struct {
		group string
		want  string
	}{
		{group: "", want: base},
		{group: "   ", want: base},
		{group: "happ", want: base + "?c=happ"},
		{group: "HAPP", want: base + "?c=happ"},
		{group: "xray", want: base + "?c=xray"},
		{group: " xRaY ", want: base + "?c=xray"},
	}

	for _, tt := range tests {
		if got := formatSubscriptionURLForClient(base, tt.group); got != tt.want {
			t.Errorf("formatSubscriptionURLForClient(%q, %q) = %q, want %q", base, tt.group, got, tt.want)
		}
	}
}
