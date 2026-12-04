package telemost

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/bogdanfinn/fhttp/httptest"
	"github.com/bogdanfinn/websocket"
)

func TestJoinCode(t *testing.T) {
	cases := map[string]string{
		"https://telemost.yandex.ru/j/11122233344455":      "11122233344455",
		"https://telemost.yandex.com/j/11122233344455?x=1": "11122233344455",
		"telemost.yandex.ru/j/11122233344455/":             "11122233344455",
		"11122233344455":                                   "11122233344455",
		"":                                                 "",
	}
	for in, want := range cases {
		if got := joinCode(in); got != want {
			t.Errorf("joinCode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseTURNAddresses(t *testing.T) {
	in := []string{
		"stun:stun.rtc.yandex.net",                   // отбрасываем
		"turn:turn.tel.yandex.net:443",               // udp
		"turn:turn.tel.yandex.net:443?transport=tcp", // tcp, без ?suffix
		"turns:turn.tel.yandex.net:5349",
	}
	got := parseTURNAddresses(in)
	want := []string{"turn.tel.yandex.net:443", "turn.tel.yandex.net:443", "turn.tel.yandex.net:5349"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestParseTurnExpiry(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	// username с будущим сроком -> TTL = срок - запас.
	exp := parseTurnExpiry("1700000600:telemost:tag:guid", now)
	if d := exp.Sub(now); d < 9*time.Minute || d > 10*time.Minute {
		t.Fatalf("ttl = %v", d)
	}
	// просроченный -> минимальный TTL, но не в прошлом.
	if parseTurnExpiry("1600000000:telemost:tag:guid", now).Before(now) {
		t.Fatal("expiry in the past")
	}
	// мусор -> fallback в будущем.
	if !parseTurnExpiry("nope", now).After(now) {
		t.Fatal("fallback not in future")
	}
}

func TestPickTurnSkipsStunKeepsCreds(t *testing.T) {
	servers := []iceServer{
		{URLs: []string{"stun:stun.rtc.yandex.net"}},
		{URLs: []string{"turn:turn.tel.yandex.net:443"}, Username: "1700000600:telemost:a:g", Credential: "pw1"},
		{URLs: []string{"turn:turn.tel.yandex.net:443?transport=tcp"}, Username: "1700000600:telemost:b:g", Credential: "pw2"},
	}
	creds, ok := pickTurn(servers, time.Unix(1_700_000_000, 0))
	if !ok {
		t.Fatal("pickTurn returned false")
	}
	if creds.Username != "1700000600:telemost:a:g" || creds.Password != "pw1" {
		t.Fatalf("creds = %+v", creds)
	}
	// Берём только адреса первой записи (одни креды): без дублей из второй.
	if len(creds.ServerAddrs) != 1 || creds.ServerAddrs[0] != "turn.tel.yandex.net:443" {
		t.Fatalf("addrs = %v", creds.ServerAddrs)
	}
	if _, ok := pickTurn([]iceServer{{URLs: []string{"stun:x"}}}, time.Now()); ok {
		t.Fatal("pickTurn accepted stun-only")
	}
}

// goloomServer отвечает как GOLOOM: читает hello, отдаёт serverHello с TURN-серверами.
func goloomServer(t *testing.T, iceJSON string, gotHello *bool) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*fhttp.Request) bool { return true }}
	return httptest.NewServer(fhttp.HandlerFunc(func(w fhttp.ResponseWriter, r *fhttp.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer func() { _ = ws.Close() }()
		var hello map[string]json.RawMessage
		if err := ws.ReadJSON(&hello); err != nil {
			t.Errorf("read hello: %v", err)
			return
		}
		if _, ok := hello["hello"]; ok {
			*gotHello = true
		}
		_ = ws.WriteMessage(websocket.TextMessage, []byte(`{"uid":"x","serverHello":{"rtcConfiguration":{"iceServers":`+iceJSON+`}}}`))
		// держим соединение, пока клиент не закроет
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}))
}

func TestHelloAndReadTurn(t *testing.T) {
	ice := `[{"urls":["stun:stun.rtc.yandex.net"],"username":"","credential":""},` +
		`{"urls":["turn:turn.tel.yandex.net:443"],"username":"1700000600:telemost:a:g","credential":"secret"},` +
		`{"urls":["turn:turn.tel.yandex.net:443?transport=tcp"],"username":"1700000600:telemost:b:g","credential":"secret2"}]`
	var gotHello bool
	srv := goloomServer(t, ice, &gotHello)
	defer srv.Close()
	wsURL := "ws" + srv.URL[len("http"):] + "/join"

	d := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	ws, _, err := d.Dial(wsURL, fhttp.Header{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	conn := connectionResponse{RoomID: "room", PeerID: "peer", Credentials: "cred"}
	conn.ClientCfg.MediaServerURL = wsURL
	creds, err := helloAndReadTurn(ws, conn, "Иван", time.Unix(1_700_000_000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !gotHello {
		t.Fatal("server did not receive hello")
	}
	if creds.Username != "1700000600:telemost:a:g" || creds.Password != "secret" {
		t.Fatalf("creds = %+v", creds)
	}
	if len(creds.ServerAddrs) != 1 || creds.ServerAddrs[0] != "turn.tel.yandex.net:443" {
		t.Fatalf("addrs = %v", creds.ServerAddrs)
	}
}

// TestJoinCallLive входит в реальную конференцию Телемоста. Запуск:
// TELEMOST_LINK=https://telemost.yandex.ru/j/<code> go test -run Live ./internal/provider/telemost/
func TestJoinCallLive(t *testing.T) {
	link := os.Getenv("TELEMOST_LINK")
	if link == "" {
		t.Skip("set TELEMOST_LINK to run the live join")
	}
	creds, ws, err := joinCall(t.Context(), nil, link)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()
	t.Logf("TURN user=%s pass=%s servers=%v exp=%s", creds.Username, creds.Password, creds.ServerAddrs, creds.ExpiresAt)
	if creds.Username == "" || len(creds.ServerAddrs) == 0 {
		t.Fatal("no creds")
	}
}
