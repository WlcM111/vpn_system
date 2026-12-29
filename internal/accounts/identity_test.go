package accounts

import (
	"strings"
	"testing"
)

func TestParseEmail(t *testing.T) {
	ok := map[string]string{
		" Ivan.Petrov@Example.COM ":   "Ivan.Petrov@example.com",
		"a@b.co":                      "a@b.co",
		"name+tag@mail.example.org":   "name+tag@mail.example.org",
		"i_v-a.n@xn--e1aybc.xn--p1ai": "i_v-a.n@xn--e1aybc.xn--p1ai",
	}
	for in, want := range ok {
		e, err := ParseEmail(in)
		if err != nil || e.Address != want || e.Key != strings.ToLower(want) {
			t.Errorf("ParseEmail(%q) = %+v, %v; want %s", in, e, err, want)
		}
	}
	bad := []string{"", "plain", "@example.com", "a@", "a@localhost", "a b@example.com", "a@exa mple.com",
		"a@[127.0.0.1]", "Имя <a@example.com>", "a@example.com\r\nBcc: x@y.z", "a@-bad.com", "a@bad-.com",
		"почта@example.com", "a@пример.рф", "a@example..com", ".a@example.com", "a@example.c",
		strings.Repeat("a", 65) + "@example.com", "a@" + strings.Repeat("b", 250) + ".com"}
	for _, in := range bad {
		if e, err := ParseEmail(in); err == nil {
			t.Errorf("ParseEmail(%q) accepted as %+v", in, e)
		}
	}
}

// Псевдонимы одного ящика дают один ключ пробного периода, но разные адреса
// входа: вход по псевдониму не открывает чужой аккаунт.
func TestMailboxClaimMergesAliasesButLoginKeyDoesNot(t *testing.T) {
	same := [][]string{
		{"ivan.petrov@gmail.com", "IvanPetrov+1@googlemail.com", "i.v.a.n.petrov@gmail.com"},
		{"ivan-petrov@yandex.ru", "ivan.petrov@ya.ru", "ivan.petrov+vpn@yandex.com"},
		{"ivan@mail.ru", "ivan+x@mail.ru"},
	}
	for _, group := range same {
		claim, keys := "", map[string]bool{}
		for _, a := range group {
			e, err := ParseEmail(a)
			if err != nil {
				t.Fatal(err)
			}
			if claim == "" {
				claim = e.MailboxClaim()
			}
			if e.MailboxClaim() != claim {
				t.Errorf("%s: claim differs inside %v", a, group)
			}
			if strings.Contains(e.MailboxClaim(), "ivan") {
				t.Errorf("claim must not contain the address: %s", e.MailboxClaim())
			}
			keys[e.Key] = true
		}
		if len(keys) != len(group) {
			t.Errorf("login keys were merged for %v", group)
		}
	}
	a, _ := ParseEmail("ivan.petrov@mail.ru")
	b, _ := ParseEmail("ivanpetrov@mail.ru")
	if a.MailboxClaim() == b.MailboxClaim() {
		t.Error("dots are significant outside gmail")
	}
}

func TestMaskEmail(t *testing.T) {
	for in, want := range map[string]string{
		"ivanov@example.com": "i***v@example.com",
		"ab@example.com":     "a***@example.com",
		"broken":             "***",
	} {
		if got := MaskEmail(in); got != want {
			t.Errorf("MaskEmail(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestParseUsername(t *testing.T) {
	for in, want := range map[string]string{
		"@Ivan_Petrov": "Ivan_Petrov", "ivan_petrov": "ivan_petrov", " @name ": "name",
		"https://t.me/Ivan_P": "Ivan_P", "t.me/ivan_p/": "ivan_p", "HTTPS://T.ME/Name5": "Name5",
	} {
		got, err := ParseUsername(in)
		if err != nil || got != want {
			t.Errorf("ParseUsername(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"", "@", "abc", "1name", "имя_имя", "na me", "@@name", "name!", "t.me/", strings.Repeat("a", 33)} {
		if got, err := ParseUsername(in); err == nil {
			t.Errorf("ParseUsername(%q) accepted as %q", in, got)
		}
	}
	if !SameUsername("Ivan_P", "ivan_p") || SameUsername("ivan", "ivan_p") {
		t.Error("SameUsername is wrong")
	}
}

func TestAccountIDRanges(t *testing.T) {
	const firstWeb = int64(4503599627370497)
	for id, tg := range map[int64]bool{0: false, -5: false, 1: true, 7_000_000_000: true, 1<<52 - 1: true, 1 << 52: false, firstWeb: false} {
		if IsTelegramID(id) != tg {
			t.Errorf("IsTelegramID(%d) = %v", id, !tg)
		}
	}
	if !IsWebID(firstWeb) || IsWebID(1<<52-1) || firstWeb >= 1<<53 {
		t.Error("web account range is wrong")
	}
}
