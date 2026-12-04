package ok

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestParseSession(t *testing.T) {
	s, err := ParseSession(` AUTHCODE=abc; JSESSIONID=s `)
	if err != nil || s.Cookies != "AUTHCODE=abc; JSESSIONID=s" {
		t.Fatalf("raw: %+v %v", s, err)
	}
	s, err = ParseSession(`{"cookies":"AUTHCODE=abc","userAgent":"UA\r\nX"}`)
	if err != nil || s.Cookies != "AUTHCODE=abc" || s.UserAgent != "" {
		t.Fatalf("json: %+v %v", s, err)
	}
	for _, bad := range []string{"", "   ", "{}", `{"cookies":""}`, "{broken"} {
		if _, err := ParseSession(bad); err == nil {
			t.Fatalf("ParseSession(%q) accepted", bad)
		}
	}
}

func TestSessionSaveLoadClear(t *testing.T) {
	paths := []string{filepath.Join(t.TempDir(), SessionFile)}
	if _, ok := LoadSession(paths); ok {
		t.Fatal("empty dir has a session")
	}
	if !SaveSession(paths, Session{Cookies: "AUTHCODE=abc", UserAgent: "UA"}) {
		t.Fatal("save failed")
	}
	s, ok := LoadSession(paths)
	if !ok || s.Cookies != "AUTHCODE=abc" || s.UserAgent != "UA" {
		t.Fatalf("load: %+v %v", s, ok)
	}
	if SaveSession(paths, Session{}) {
		t.Fatal("saved an empty session")
	}
	if err := ClearSession(paths); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadSession(paths); ok {
		t.Fatal("session survived Clear")
	}
}

func TestResolveSessionRequiresAccount(t *testing.T) {
	t.Setenv("OK_COOKIES", "")
	t.Setenv("HOME", t.TempDir())
	if _, err := ResolveSession(); !errors.Is(err, ErrSessionRequired) {
		t.Fatalf("err = %v, want ErrSessionRequired", err)
	}
}
