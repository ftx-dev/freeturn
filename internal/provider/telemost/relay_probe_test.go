package telemost

import (
	"net"
	"os"
	"testing"
	"time"

	"github.com/pion/stun/v4"
	"github.com/pion/turn/v5"
	"github.com/samosvalishe/free-turn-proxy/internal/netconn"
)

// TestRelayToExternalLive проверяет самое спорное звено: релеит ли TURN Телемоста
// данные на ПРОИЗВОЛЬНЫЙ внешний пир (не медиасервер Яндекса). Аллоцируем и шлём
// STUN Binding на публичный STUN google через relay; ответ = релей наружу работает.
// Запуск: TELEMOST_LINK=https://telemost.yandex.ru/j/<code> go test -run RelayToExternalLive ./internal/provider/telemost/
func TestRelayToExternalLive(t *testing.T) {
	link := os.Getenv("TELEMOST_LINK")
	if link == "" {
		t.Skip("set TELEMOST_LINK")
	}
	creds, ws, err := joinCall(t.Context(), nil, link)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()
	t.Logf("creds user=%s servers=%v", creds.Username, creds.ServerAddrs)

	// Берём UDP-адрес TURN (первый). Dial UDP transport.
	server := creds.ServerAddrs[0]
	conn, err := net.ListenPacket("udp4", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	client, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: server,
		TURNServerAddr: server,
		Conn:           conn,
		Net:            netconn.New(),
		Username:       creds.Username,
		Password:       creds.Password,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Listen(); err != nil {
		t.Fatal(err)
	}
	relay, err := client.Allocate()
	if err != nil {
		t.Fatalf("allocate failed (Yandex blocked allocations?): %v", err)
	}
	defer func() { _ = relay.Close() }()
	t.Logf("ALLOCATE OK relayed=%s", relay.LocalAddr())

	// Публичный STUN как произвольный внешний пир (не медиасервер Яндекса).
	peer, err := net.ResolveUDPAddr("udp4", "stun.l.google.com:19302")
	if err != nil {
		t.Fatal(err)
	}
	req := stun.MustBuild(stun.TransactionID, stun.BindingRequest)
	if _, err := relay.WriteTo(req.Raw, peer); err != nil {
		t.Fatalf("relay WriteTo external peer FAILED (permission blocked): %v", err)
	}
	t.Logf("WriteTo external peer %s OK (permission accepted)", peer)

	_ = relay.SetReadDeadline(time.Now().Add(8 * time.Second))
	buf := make([]byte, 1500)
	n, from, err := relay.ReadFrom(buf)
	if err != nil {
		t.Fatalf("NO RESPONSE via relay from external peer: %v — Yandex TURN does NOT relay data to arbitrary peers", err)
	}
	t.Logf("GOT %d bytes via relay from %s — relay-to-external WORKS", n, from)
}
