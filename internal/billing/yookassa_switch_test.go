package billing

import (
	"strings"
	"testing"
)

// YOOKASSA_CHECKOUT_ENABLED выключает «Способ 2» теми же значениями, что и
// PLATEGA_ENABLED; пустое и любое другое значение способ не выключает.
func TestYooKassaCheckoutSwitch(t *testing.T) {
	for v, off := range map[string]bool{
		"": false, "true": false, "1": false, "yes": false,
		"false": true, "0": true, "no": true, " False ": true, "NO": true,
	} {
		t.Setenv("YOOKASSA_CHECKOUT_ENABLED", v)
		if got := yooKassaCheckoutSwitchedOff(); got != off {
			t.Errorf("YOOKASSA_CHECKOUT_ENABLED=%q: switched off = %v, want %v", v, got, off)
		}
	}
}

func TestYooKassaCheckoutAvailable(t *testing.T) {
	for _, tc := range []struct {
		cfg  ServiceConfig
		want bool
	}{
		{ServiceConfig{ShopID: "shop", SecretKey: "key"}, true},
		{ServiceConfig{ShopID: "shop", SecretKey: "key", YooKassaCheckoutDisabled: true}, false},
		{ServiceConfig{ShopID: "", SecretKey: "key"}, false},
		{ServiceConfig{ShopID: "shop", SecretKey: ""}, false},
	} {
		if got := (&Service{cfg: tc.cfg}).yooKassaCheckoutAvailable(); got != tc.want {
			t.Errorf("cfg %+v: available = %v, want %v", tc.cfg, got, tc.want)
		}
	}
}

// Ошибка создания счёта Platega предлагает «Способ 2», только если он сейчас
// принимает оплату.
func TestPlategaCreateFailedNotificationRespectsYooKassaSwitch(t *testing.T) {
	for _, ambiguous := range []bool{false, true} {
		on := plategaCreateFailedNotification(1, ambiguous, true)
		if !strings.Contains(on.Message, methodLabelYooKassa) {
			t.Errorf("ambiguous=%v, YooKassa on: %q", ambiguous, on.Message)
		}
		off := plategaCreateFailedNotification(1, ambiguous, false)
		if strings.Contains(off.Message, methodLabelYooKassa) || !strings.Contains(off.Message, methodLabelPlatega) ||
			!strings.Contains(strings.ToLower(off.Message), "деньги не списывались") {
			t.Errorf("ambiguous=%v, YooKassa off: %q", ambiguous, off.Message)
		}
	}
}

// Ошибка создания платежа YooKassa предлагает «Способ 1», только если Platega
// сейчас принимает оплату.
func TestYooKassaCreateFailedMessageRespectsPlategaAvailability(t *testing.T) {
	on := yooKassaCreateFailedMessage(true)
	if !strings.Contains(on, methodLabelPlatega) || !strings.Contains(on, methodLabelYooKassa) {
		t.Errorf("Platega on: %q", on)
	}
	off := yooKassaCreateFailedMessage(false)
	if strings.Contains(off, methodLabelPlatega) || !strings.Contains(off, methodLabelYooKassa) ||
		!strings.Contains(strings.ToLower(off), "деньги не списывались") {
		t.Errorf("Platega off: %q", off)
	}
}
