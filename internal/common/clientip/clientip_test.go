package clientip

import (
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestFromRequest(t *testing.T) {
	cases := []struct {
		name, remote, realIP, want string
	}{
		{"за nginx через шлюз Docker", "172.18.0.1:51234", "185.71.76.5", "185.71.76.5"},
		{"за nginx, клиент IPv6", "127.0.0.1:40000", "2a02:5180::17", "2a02:5180::17"},
		{"прямое соединение: заголовку не верим", "203.0.113.9:443", "185.71.76.5", "203.0.113.9"},
		{"за прокси без заголовка", "172.18.0.1:51234", "", "172.18.0.1"},
		{"за прокси с мусором в заголовке", "172.18.0.1:51234", "185.71.76.5, 1.1.1.1", "172.18.0.1"},
		{"IPv4 в записи IPv6", "[::ffff:172.18.0.1]:51234", "::ffff:185.71.76.5", "185.71.76.5"},
		{"нераспознанный адрес", "pipe", "185.71.76.5", "invalid IP"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", nil)
			r.RemoteAddr = c.remote
			if c.realIP != "" {
				r.Header.Set("X-Real-IP", c.realIP)
			}
			if got := FromRequest(r).String(); got != c.want {
				t.Fatalf("got %s, want %s", got, c.want)
			}
		})
	}
}

func TestNetwork(t *testing.T) {
	cases := map[string]string{
		"203.0.113.77":        "203.0.113.0/24",
		"2001:db8:1:2:3::4":   "2001:db8:1::/48",
		"fe80::1%eth0":        "fe80::/48",
		"::ffff:203.0.113.77": "203.0.113.0/24",
	}
	for in, want := range cases {
		if got := Network(netip.MustParseAddr(in).Unmap()); got != want {
			t.Errorf("Network(%s) = %s, want %s", in, got, want)
		}
	}
	if got := Network(netip.Addr{}); got != "unknown" {
		t.Errorf("Network(zero) = %s", got)
	}
}
