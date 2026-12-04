package ok

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"

	"github.com/samosvalishe/free-turn-proxy/internal/statedir"
)

// SessionFile - имя файла с сохранённой веб-сессией OK в statedir.
const SessionFile = "ok_session.json"

// ErrSessionRequired - нет сессии учётной записи OK или OK её не принял:
// без входа в аккаунт OK не пускает в звонок по ссылке.
var ErrSessionRequired = errors.New("OK: sign in to an OK account (session missing or expired)")

// Session - веб-сессия учётной записи OK: куки ok.ru и User-Agent браузера, где их получили.
type Session struct {
	Cookies   string `json:"cookies"`
	UserAgent string `json:"userAgent,omitempty"`
}

// ParseSession принимает JSON ({"cookies": ..., "userAgent": ...}) или строку кук "a=b; c=d".
func ParseSession(raw string) (Session, error) {
	raw = strings.TrimSpace(raw)
	var s Session
	if strings.HasPrefix(raw, "{") {
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			return Session{}, err
		}
	} else {
		s.Cookies = raw
	}
	s.Cookies = strings.TrimSpace(s.Cookies)
	s.UserAgent = strings.TrimSpace(s.UserAgent)
	if strings.ContainsAny(s.UserAgent, "\r\n") {
		s.UserAgent = ""
	}
	if len(parseCookies(s.Cookies)) == 0 {
		return Session{}, errors.New("OK session: no cookies")
	}
	return s, nil
}

func parseCookies(header string) []*http.Cookie {
	cs, err := http.ParseCookie(header)
	if err != nil {
		return nil
	}
	return cs
}

// DefaultSessionPaths - пути ok_session.json в statedir.
func DefaultSessionPaths() []string { return statedir.Paths(SessionFile) }

// LoadSession возвращает первую валидную сессию по путям statedir.
func LoadSession(paths []string) (Session, bool) {
	for _, b := range statedir.ReadEach(paths) {
		if s, err := ParseSession(string(b)); err == nil {
			return s, true
		}
	}
	return Session{}, false
}

// SaveSession атомарно сохраняет сессию в первый доступный путь.
func SaveSession(paths []string, s Session) bool {
	if len(paths) == 0 || len(parseCookies(s.Cookies)) == 0 {
		return false
	}
	b, err := json.Marshal(s)
	if err != nil {
		return false
	}
	return statedir.WriteFirst(paths, b)
}

// ClearSession удаляет сохранённую сессию.
func ClearSession(paths []string) error { return statedir.RemoveAll(paths) }

// ResolveSession берёт сессию из OK_COOKIES (и OK_USER_AGENT), иначе из statedir.
// Сессия из окружения сохраняется для следующих запусков.
func ResolveSession() (Session, error) {
	if env := strings.TrimSpace(os.Getenv("OK_COOKIES")); env != "" {
		s, err := ParseSession(env)
		if err != nil {
			return Session{}, errors.Join(ErrSessionRequired, err)
		}
		if ua := strings.TrimSpace(os.Getenv("OK_USER_AGENT")); ua != "" && !strings.ContainsAny(ua, "\r\n") {
			s.UserAgent = ua
		}
		SaveSession(DefaultSessionPaths(), s)
		return s, nil
	}
	if s, ok := LoadSession(DefaultSessionPaths()); ok {
		return s, nil
	}
	return Session{}, ErrSessionRequired
}
