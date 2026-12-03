// Package ok handles guest authentication for OK Calls.
package ok

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	callsAPI          = "https://calls.okcdn.ru/fb.do"
	webApplicationKey = "CPCCMQKGDIHBABABA"
	guestLoginTimeout = 15 * time.Second
	maxLoginResponse  = 64 << 10
)

type guestSessionData struct {
	Version       int     `json:"version"`
	DeviceID      string  `json:"device_id"`
	ClientVersion float64 `json:"client_version"`
	ClientType    string  `json:"client_type"`
}

// FetchGuestSessionKey opens a guest session without an OK or VK account.
// The session key authenticates API calls. It does not identify a call or authorize a TURN allocation.
func FetchGuestSessionKey(ctx context.Context, client *http.Client) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, guestLoginTimeout)
	defer cancel()

	deviceID, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("OK guest login: generate device ID: %w", err)
	}
	// Preserve the anonymous session data from the pre-5.0.0 VK flow,
	// using the application key sent by the OK Calls web client.
	sessionData, err := json.Marshal(guestSessionData{
		Version:       2,
		DeviceID:      deviceID.String(),
		ClientVersion: 1.1,
		ClientType:    "SDK_JS",
	})
	if err != nil {
		return "", fmt.Errorf("OK guest login: encode session data: %w", err)
	}
	form := url.Values{
		"application_key": {webApplicationKey},
		"format":          {"JSON"},
		"method":          {"auth.anonymLogin"},
		"session_data":    {string(sessionData)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callsAPI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("OK guest login: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://ok.ru")

	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("OK guest login: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("OK guest login: HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxLoginResponse+1))
	if err != nil {
		return "", fmt.Errorf("OK guest login: read response: %w", err)
	}
	if len(body) > maxLoginResponse {
		return "", fmt.Errorf("OK guest login: response too large")
	}
	var result struct {
		SessionKey string `json:"session_key"`
		ErrorCode  int    `json:"error_code"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return "", fmt.Errorf("OK guest login: decode response: %w", err)
	}
	if result.ErrorCode != 0 {
		return "", fmt.Errorf("OK guest login: API error %d", result.ErrorCode)
	}
	if strings.TrimSpace(result.SessionKey) == "" {
		return "", fmt.Errorf("OK guest login: missing session key")
	}
	return result.SessionKey, nil
}
