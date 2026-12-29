// Package clientip определяет адрес клиента за обратным прокси проекта.
//
// Все публичные домены принимает nginx на хосте и проксирует на порты,
// опубликованные только на 127.0.0.1. Контейнер видит такой запрос с адреса
// шлюза сети Docker, поэтому r.RemoteAddr — это адрес прокси, а не клиента.
// Настоящий адрес nginx кладёт в X-Real-IP и всегда перезаписывает заголовок,
// присланный клиентом.
package clientip

import (
	"net/http"
	"net/netip"
	"strings"
)

// FromRequest возвращает адрес клиента. Заголовку X-Real-IP верим, только если
// соединение пришло из закрытой сети (loopback, частные диапазоны): снаружи к
// контейнеру можно попасть лишь через nginx. Для прямого соединения заголовок
// игнорируется — иначе любой клиент подставил бы себе чужой адрес.
func FromRequest(r *http.Request) netip.Addr {
	peer := parseHost(r.RemoteAddr)
	if !behindProxy(peer) {
		return peer
	}
	if real := parseHost(r.Header.Get("X-Real-IP")); real.IsValid() {
		return real
	}
	return peer
}

func behindProxy(a netip.Addr) bool {
	return a.IsValid() && (a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast())
}

// parseHost разбирает «адрес» или «адрес:порт». Нераспознанное значение даёт
// нулевой адрес (IsValid() == false).
func parseHost(s string) netip.Addr {
	s = strings.TrimSpace(s)
	if s == "" {
		return netip.Addr{}
	}
	if ap, err := netip.ParseAddrPort(s); err == nil {
		return ap.Addr().Unmap()
	}
	a, err := netip.ParseAddr(strings.Trim(s, "[]"))
	if err != nil {
		return netip.Addr{}
	}
	return a.Unmap()
}

// Network — сеть клиента для лимитов: /24 для IPv4 и /48 для IPv6. Отдельный
// адрес для лимита не годится: абоненту IPv6 выдают целую подсеть, и адрес
// меняется по его желанию.
func Network(a netip.Addr) string {
	if !a.IsValid() {
		return "unknown"
	}
	bits := 48
	if a.Is4() {
		bits = 24
	}
	p, err := a.WithZone("").Prefix(bits)
	if err != nil {
		return "unknown"
	}
	return p.String()
}

// Address — отдельный абонент: адрес IPv4 или сеть /64 для IPv6.
func Address(a netip.Addr) string {
	if !a.IsValid() {
		return "unknown"
	}
	if a.Is4() {
		return a.String()
	}
	p, err := a.WithZone("").Prefix(64)
	if err != nil {
		return "unknown"
	}
	return p.String()
}
