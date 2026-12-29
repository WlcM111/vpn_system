package webauth

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

var testSecret = strings.Repeat("0f", 32)

func testKeys(t *testing.T, secret string) *Keys {
	t.Helper()
	k, err := NewKeys(secret)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestNewKeysRejectsWeakSecrets(t *testing.T) {
	for _, s := range []string{"", "secret", strings.Repeat("0f", 31), strings.Repeat("zz", 32)} {
		if _, err := NewKeys(s); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
	k := testKeys(t, testSecret)
	if bytes.Equal(k.code, k.ticket) || bytes.Equal(k.code, k.digest) {
		t.Fatal("keys of different purposes are equal")
	}
	if bytes.Equal(k.Digest("ab", "c"), k.Digest("a", "bc")) {
		t.Fatal("digest does not separate scope and value")
	}
}

func TestTicket(t *testing.T) {
	k := testKeys(t, testSecret)
	now := time.Date(2026, 12, 28, 12, 0, 0, 123e6, time.UTC)
	in := Ticket{AccountID: 4503599627370500, Platform: "ios", Client: "v2rage", IssuedAt: now}
	s, err := k.Seal(in)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := k.Open(s, now.Add(29*24*time.Hour)); err != nil || out != in {
		t.Fatalf("%+v %v", out, err)
	}
	if again, _ := k.Seal(in); again == s {
		t.Fatal("tickets of the same content must differ")
	}
	tampered := []byte(s)
	tampered[len(tampered)/2] ^= 1
	for name, c := range map[string]struct {
		s  string
		at time.Time
		k  *Keys
	}{
		"expired":        {s, now.Add(ticketTTL + time.Second), k},
		"from future":    {s, now.Add(-time.Hour), k},
		"tampered":       {string(tampered), now, k},
		"another secret": {s, now, testKeys(t, strings.Repeat("1a", 32))},
		"empty":          {"", now, k},
		"garbage":        {"@@@", now, k},
	} {
		if _, err := c.k.Open(c.s, c.at); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	url, err := k.ConnectURL("https://house.example", in)
	if err != nil || !strings.HasPrefix(url, "https://house.example/connect#t=") {
		t.Fatalf("%s %v", url, err)
	}
}

func TestCodes(t *testing.T) {
	seen := map[string]bool{}
	for range 200 {
		c := newCode()
		if n, ok := NormalizeCode(c); !ok || n != c {
			t.Fatalf("code %q", c)
		}
		seen[c] = true
	}
	if len(seen) < 190 {
		t.Fatalf("codes repeat: %d unique of 200", len(seen))
	}
	for in, want := range map[string]string{" 123 456 ": "123456", "123-456": "123456", "012345": "012345"} {
		if got, ok := NormalizeCode(in); !ok || got != want {
			t.Errorf("%q → %q", in, got)
		}
	}
	for _, in := range []string{"", "12345", "1234567", "12a456", "１２３４５６"} {
		if _, ok := NormalizeCode(in); ok {
			t.Errorf("accepted %q", in)
		}
	}
	if !IsStartParam("w"+NewToken()) || IsStartParam("ref_abc") || IsStartParam("w") {
		t.Error("start parameter is recognised incorrectly")
	}
}
