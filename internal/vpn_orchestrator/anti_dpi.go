package vpn_orchestrator

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// FragmentConfig описывает параметры фрагментации TCP/TLS ClientHello,
// передаваемые в клиентские ссылки подписки.
type FragmentConfig struct {
	Length   string
	Interval string
	Packets  string
}

// Enabled возвращает true, если заданы все три параметра фрагментации.
func (c FragmentConfig) Enabled() bool {
	return strings.TrimSpace(c.Length) != "" &&
		strings.TrimSpace(c.Interval) != "" &&
		strings.TrimSpace(c.Packets) != ""
}

// Validate проверяет согласованность и формат параметров фрагментации.
func (c FragmentConfig) Validate() error {
	l := strings.TrimSpace(c.Length)
	iv := strings.TrimSpace(c.Interval)
	p := strings.TrimSpace(c.Packets)
	if l == "" && iv == "" && p == "" {
		return nil
	}
	if l == "" || iv == "" || p == "" {
		return fmt.Errorf("fragment length, interval and packets must all be set together")
	}
	if err := xhttpRange(l); err != nil {
		return fmt.Errorf("fragment_length: %w", err)
	}
	if err := xhttpRange(iv); err != nil {
		return fmt.Errorf("fragment_interval: %w", err)
	}
	if p != "tlshello" && xhttpRange(p) != nil {
		return fmt.Errorf("fragment_packets must be \"tlshello\" or a numeric range")
	}
	return nil
}

// validateHysteriaMport проверяет синтаксис списка UDP-портов/диапазонов mport
// (например, "20000-32000" или "20000-25000,30000").
func validateHysteriaMport(mport string) error {
	trimmed := strings.TrimSpace(mport)
	if trimmed == "" {
		return nil
	}
	if strings.IndexFunc(trimmed, func(r rune) bool {
		return (r < '0' || r > '9') && r != '-' && r != ','
	}) >= 0 {
		return fmt.Errorf("mport must contain only digits, '-' and ','")
	}
	for _, token := range strings.Split(trimmed, ",") {
		if token == "" {
			return fmt.Errorf("mport contains empty port range")
		}
		parts := strings.Split(token, "-")
		if len(parts) > 2 {
			return fmt.Errorf("invalid port range %q", token)
		}
		var first int64
		for i, part := range parts {
			if part == "" {
				return fmt.Errorf("invalid port range %q", token)
			}
			n, err := strconv.ParseInt(part, 10, 32)
			if err != nil || n < 1 || n > 65535 || (i > 0 && n < first) {
				return fmt.Errorf("invalid port number in mport %q", token)
			}
			first = n
		}
	}
	return nil
}

type finalMaskFragmentSettings struct {
	Packets string   `json:"packets"`
	Lengths []string `json:"lengths"`
	Delays  []string `json:"delays"`
}

type finalMaskEntry struct {
	Type     string                    `json:"type"`
	Settings finalMaskFragmentSettings `json:"settings"`
}

type finalMaskPayload struct {
	TCP []finalMaskEntry `json:"tcp"`
}

// buildClientFragmentParams кодирует параметры фрагментации в формат
// конкретного VPN-клиента:
//   - Happ / Streisand / Unknown: fragment=length,interval,packets
//   - Incy: fragmentPackets=...&fragmentLength=...&fragmentInterval=...
//   - v2RayTun: fm=<url-encoded Xray v26 FinalMask JSON>
func buildClientFragmentParams(family clientFamily, cfg FragmentConfig) []string {
	if !cfg.Enabled() || cfg.Validate() != nil {
		return nil
	}
	l := strings.TrimSpace(cfg.Length)
	iv := strings.TrimSpace(cfg.Interval)
	p := strings.TrimSpace(cfg.Packets)

	switch family {
	case clientFamilyIncy:
		return []string{
			"fragmentPackets=" + url.QueryEscape(p),
			"fragmentLength=" + url.QueryEscape(l),
			"fragmentInterval=" + url.QueryEscape(iv),
		}
	case clientFamilyV2RayTun:
		payload := finalMaskPayload{
			TCP: []finalMaskEntry{
				{
					Type: "fragment",
					Settings: finalMaskFragmentSettings{
						Packets: p,
						Lengths: []string{l},
						Delays:  []string{iv},
					},
				},
			},
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil
		}
		return []string{"fm=" + url.QueryEscape(string(raw))}
	default:
		// Все три поля уже прошли строгую валидацию [0-9a-z-]; запятые
		// намеренно остаются неэкранированными по спецификации Happ/Streisand.
		return []string{"fragment=" + l + "," + iv + "," + p}
	}
}
