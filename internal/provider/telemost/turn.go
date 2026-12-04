// Package telemost получает анонимные TURN-реквизиты из гостевой медиасессии
// Яндекс Телемоста (медиаплатформа GOLOOM) для режима relay. Учётная запись не нужна.
package telemost

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/bogdanfinn/websocket"
	"github.com/google/uuid"

	"github.com/samosvalishe/free-turn-proxy/internal/namegen"
)

const (
	// Публичная ссылка на конференцию, по которой cloud-api отдаёт параметры входа.
	conferenceURIBase = "https://telemost.yandex.ru/j/"
	joinPageBase      = "https://telemost.yandex.com/j/"
	connectionAPIBase = "https://cloud-api.yandex.com/telemost_front/v2/telemost/conferences/"
	clientVersion     = "3.8.3"
	origin            = "https://telemost.yandex.com"
	userAgent         = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

	joinTimeout = 20 * time.Second
	maxBody     = 1 << 20

	// Срок годности TURN-кредов (coturn REST, username = "<expiryUnix>:telemost:<tag>:<guid>").
	credentialLifetime = 10 * time.Minute
	cacheSafetyMargin  = 60 * time.Second
	minCredentialTTL   = 1 * time.Minute
)

// ErrInvalidJoinLink означает, что конференция недоступна гостю (ссылка неверна или
// встреча не идёт): cloud-api не отдаёт room_id.
var ErrInvalidJoinLink = fmt.Errorf("telemost join: conference is not active (link invalid or meeting not started)")

// TurnCredentials - анонимные WebRTC TURN-реквизиты из медиасессии GOLOOM.
type TurnCredentials struct {
	Username    string
	Password    string
	ServerAddrs []string
	ExpiresAt   time.Time
}

// connectionResponse - ответ cloud-api .../connection: параметры входа в GOLOOM.
type connectionResponse struct {
	RoomID      string `json:"room_id"`
	PeerID      string `json:"peer_id"`
	Credentials string `json:"credentials"`
	ClientCfg   struct {
		MediaServerURL string `json:"media_server_url"`
	} `json:"client_configuration"`
}

// serverHello - ответ GOLOOM на hello; rtcConfiguration несёт TURN-серверы.
type serverHelloMsg struct {
	ServerHello struct {
		RTCConfiguration struct {
			IceServers []iceServer `json:"iceServers"`
		} `json:"rtcConfiguration"`
	} `json:"serverHello"`
}

type iceServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

// joinCall входит в конференцию как анонимный гость и возвращает TURN-реквизиты
// вместе с открытым сигнальным WebSocket GOLOOM (его держит heldCall, пока жив VPN).
// Закрыть ws обязан вызывающий.
func joinCall(ctx context.Context, client *http.Client, link string) (TurnCredentials, *websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, joinTimeout)
	defer cancel()

	code := joinCode(link)
	if code == "" {
		return TurnCredentials{}, nil, ErrInvalidJoinLink
	}
	name := namegen.Generate()

	jar, err := cookiejar.New(nil)
	if err != nil {
		return TurnCredentials{}, nil, fmt.Errorf("telemost join: cookie jar: %w", err)
	}
	c := http.Client{Jar: jar}
	if client != nil {
		c.Transport = client.Transport
	}

	// 1. Открываем страницу конференции - cloud-api ждёт пользовательские куки (yandexuid).
	seedCookies(ctx, &c, code)

	// 2. Берём параметры входа (room_id, peer_id, credentials, адрес GOLOOM).
	conn, err := fetchConnection(ctx, &c, code, name)
	if err != nil {
		return TurnCredentials{}, nil, err
	}

	// 3. Открываем GOLOOM и шлём hello; serverHello несёт TURN-реквизиты.
	ws, err := dialGoloom(ctx, client, conn.ClientCfg.MediaServerURL)
	if err != nil {
		return TurnCredentials{}, nil, err
	}
	creds, err := helloAndReadTurn(ws, conn, name, time.Now())
	if err != nil {
		_ = ws.Close()
		return TurnCredentials{}, nil, err
	}
	return creds, ws, nil
}

func seedCookies(ctx context.Context, c *http.Client, code string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, joinPageBase+code, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := c.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBody))
	_ = resp.Body.Close()
}

func fetchConnection(ctx context.Context, c *http.Client, code, name string) (connectionResponse, error) {
	q := url.Values{
		"next_gen_media_platform_allowed": {"true"},
		"display_name":                    {name},
		"waiting_room_supported":          {"true"},
	}
	api := connectionAPIBase + url.PathEscape(conferenceURIBase+code) + "/connection?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, api, nil)
	if err != nil {
		return connectionResponse{}, fmt.Errorf("telemost join: build connection request: %w", err)
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Origin", origin)
	req.Header.Set("Referer", origin+"/")
	req.Header.Set("x-telemost-client-version", clientVersion)
	req.Header.Set("client-instance-id", uuid.NewString())
	req.Header.Set("idempotency-key", uuid.NewString())

	resp, err := c.Do(req)
	if err != nil {
		return connectionResponse{}, fmt.Errorf("telemost join: connection: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if resp.StatusCode != http.StatusOK {
		return connectionResponse{}, fmt.Errorf("telemost join: connection HTTP status %d", resp.StatusCode)
	}
	var conn connectionResponse
	if err := json.Unmarshal(body, &conn); err != nil {
		return connectionResponse{}, fmt.Errorf("telemost join: decode connection: %w", err)
	}
	if conn.RoomID == "" || conn.PeerID == "" || conn.Credentials == "" || conn.ClientCfg.MediaServerURL == "" {
		return connectionResponse{}, ErrInvalidJoinLink
	}
	return conn, nil
}

func dialGoloom(ctx context.Context, client *http.Client, endpoint string) (*websocket.Conn, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "wss" && u.Scheme != "ws") || u.Host == "" {
		return nil, fmt.Errorf("telemost join: bad media server url")
	}
	d := websocket.Dialer{HandshakeTimeout: joinTimeout}
	if t, ok := transportOf(client); ok && t.DialContext != nil {
		d.NetDialContext = t.DialContext
	}
	h := fhttp.Header{}
	h.Set("Origin", origin)
	h.Set("User-Agent", userAgent)
	ws, _, err := d.DialContext(ctx, endpoint, h)
	if err != nil {
		return nil, fmt.Errorf("telemost join: goloom dial: %w", err)
	}
	return ws, nil
}

// helloAndReadTurn шлёт hello гостя и вытаскивает TURN-реквизиты из serverHello.
func helloAndReadTurn(ws *websocket.Conn, conn connectionResponse, name string, now time.Time) (TurnCredentials, error) {
	meta := map[string]any{"name": name, "role": "SPEAKER", "description": "", "sendAudio": false, "sendVideo": false}
	hello := map[string]any{
		"uid": uuid.NewString(),
		"hello": map[string]any{
			"participantMeta":       meta,
			"participantAttributes": map[string]any{"name": name, "role": "SPEAKER", "description": ""},
			"sendAudio":             false,
			"sendVideo":             false,
			"sendSharing":           false,
			"participantId":         conn.PeerID,
			"roomId":                conn.RoomID,
			"serviceName":           "telemost",
			"credentials":           conn.Credentials,
			// Гость не публикует и не принимает медиа: нам нужны только TURN-реквизиты.
			"disablePublisher":       true,
			"disableSubscriber":      true,
			"disableSubscriberAudio": true,
			"capabilitiesOffer": map[string]any{
				"offerAnswerMode":        []string{"SEPARATE"},
				"initialSubscriberOffer": []string{"ON_HELLO"},
			},
			"sdkInitializationId": uuid.NewString(),
			"sdkInfo":             map[string]any{"implementation": "browser", "version": "6.8.0", "userAgent": userAgent, "hwConcurrency": 8},
		},
	}
	// Дедлайны сокета - по реальным часам (now служит только для срока годности кредов).
	_ = ws.SetWriteDeadline(time.Now().Add(joinTimeout))
	if err := ws.WriteJSON(hello); err != nil {
		return TurnCredentials{}, fmt.Errorf("telemost join: hello: %w", err)
	}
	_ = ws.SetReadDeadline(time.Now().Add(joinTimeout))
	for i := 0; i < 16; i++ {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return TurnCredentials{}, fmt.Errorf("telemost join: read serverHello: %w", err)
		}
		if !strings.Contains(string(data), "serverHello") {
			continue
		}
		var m serverHelloMsg
		if err := json.Unmarshal(data, &m); err != nil {
			return TurnCredentials{}, fmt.Errorf("telemost join: decode serverHello: %w", err)
		}
		creds, ok := pickTurn(m.ServerHello.RTCConfiguration.IceServers, now)
		if !ok {
			return TurnCredentials{}, fmt.Errorf("telemost join: no TURN server in serverHello")
		}
		_ = ws.SetReadDeadline(time.Time{})
		return creds, nil
	}
	return TurnCredentials{}, fmt.Errorf("telemost join: serverHello not received")
}

// pickTurn выбирает TURN-серверы с реквизитами (STUN без username пропускаем).
func pickTurn(servers []iceServer, now time.Time) (TurnCredentials, bool) {
	var addrs []string
	var user, pass string
	for _, s := range servers {
		if s.Username == "" || s.Credential == "" {
			continue
		}
		a := parseTURNAddresses(s.URLs)
		if len(a) == 0 {
			continue
		}
		// Все записи делят одни креды (отличается только тег в username); берём первые.
		if user == "" {
			user, pass = s.Username, s.Credential
		}
		if s.Username == user {
			addrs = append(addrs, a...)
		}
	}
	if user == "" || len(addrs) == 0 {
		return TurnCredentials{}, false
	}
	return TurnCredentials{
		Username:    user,
		Password:    pass,
		ServerAddrs: dedupe(addrs),
		ExpiresAt:   parseTurnExpiry(user, now),
	}, true
}

func dedupe(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := in[:0]
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// joinCode извлекает код конференции из ссылки .../j/<code> или возвращает очищенный код.
func joinCode(link string) string {
	s := strings.TrimSpace(link)
	if idx := strings.LastIndex(s, "/j/"); idx != -1 {
		s = s[idx+len("/j/"):]
	}
	if idx := strings.IndexAny(s, "/?#"); idx != -1 {
		s = s[:idx]
	}
	return s
}

// parseTURNAddresses оставляет только turn:/turns: адреса (host:port без схемы и ?transport).
func parseTURNAddresses(rawURLs []string) []string {
	addrs := make([]string, 0, len(rawURLs))
	for _, raw := range rawURLs {
		raw = strings.TrimSpace(raw)
		if !strings.HasPrefix(raw, "turn:") && !strings.HasPrefix(raw, "turns:") {
			continue // stun - не умеет relay
		}
		clean, _, _ := strings.Cut(raw, "?")
		addr := strings.TrimPrefix(strings.TrimPrefix(clean, "turn:"), "turns:")
		if addr = strings.TrimSpace(addr); addr != "" {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

// parseTurnExpiry берёт срок из username "<expiryUnix>:telemost:<tag>:<guid>".
func parseTurnExpiry(username string, now time.Time) time.Time {
	fallback := now.Add(credentialLifetime - cacheSafetyMargin)
	expStr, _, ok := strings.Cut(username, ":")
	if !ok {
		return fallback
	}
	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || exp <= 0 {
		return fallback
	}
	ttl := time.Unix(exp, 0).Sub(now) - cacheSafetyMargin
	if ttl < minCredentialTTL {
		ttl = minCredentialTTL
	}
	return now.Add(ttl)
}

func transportOf(c *http.Client) (*http.Transport, bool) {
	if c == nil {
		return nil, false
	}
	t, ok := c.Transport.(*http.Transport)
	return t, ok
}
