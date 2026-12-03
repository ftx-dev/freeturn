package ok

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestFetchGuestSessionKey(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		defer func() { _ = req.Body.Close() }()
		if req.Method != http.MethodPost || req.URL.String() != "https://calls.okcdn.ru/fb.do" {
			t.Fatalf("unexpected request: %s %s", req.Method, req.URL)
		}
		if got := req.Header.Get("Origin"); got != "https://ok.ru" {
			t.Fatalf("Origin = %q", got)
		}
		if err := req.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if req.PostForm.Get("method") != "auth.anonymLogin" || req.PostForm.Get("format") != "JSON" || req.PostForm.Get("application_key") != "CPCCMQKGDIHBABABA" {
			t.Fatal("unexpected guest login form")
		}
		var session guestSessionData
		if err := json.Unmarshal([]byte(req.PostForm.Get("session_data")), &session); err != nil {
			t.Fatal(err)
		}
		id, err := uuid.Parse(session.DeviceID)
		if err != nil || id.Version() != 4 || session.Version != 2 || session.ClientVersion != 1.1 || session.ClientType != "SDK_JS" {
			t.Fatal("unexpected guest session data")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"session_key":"test-key"}`))}, nil
	})}

	key, err := FetchGuestSessionKey(t.Context(), client)
	if err != nil || key != "test-key" {
		t.Fatalf("FetchGuestSessionKey = %q, %v", key, err)
	}
}

func TestFetchGuestSessionKeyErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"rate limited", http.StatusTooManyRequests, "", "HTTP status 429"},
		{"API error", http.StatusOK, `{"error_code":104,"session_key":"unusable-key"}`, "API error 104"},
		{"missing key", http.StatusOK, `{"session_key":" "}`, "missing session key"},
		{"malformed response", http.StatusOK, `{"session_key":`, "decode response"},
		{"large response", http.StatusOK, strings.Repeat(" ", maxLoginResponse+1), "response too large"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				_ = req.Body.Close()
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}
			key, err := FetchGuestSessionKey(t.Context(), client)
			if key != "" || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q with an empty key, got %q, %v", tc.want, key, err)
			}
		})
	}
}

func TestFetchGuestSessionKeyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		_ = req.Body.Close()
		return nil, req.Context().Err()
	})}
	if _, err := FetchGuestSessionKey(ctx, client); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
}

func TestFetchGuestSessionKeyLive(t *testing.T) {
	if os.Getenv("FREETURN_TEST_OK_LIVE") != "1" {
		t.Skip("set FREETURN_TEST_OK_LIVE=1 to test OK Calls guest login")
	}
	if _, err := FetchGuestSessionKey(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}
