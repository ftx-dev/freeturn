package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/amnezia-vpn/amneziawg-go/v3/conn"
	"github.com/amnezia-vpn/amneziawg-go/v3/device"
	"github.com/amnezia-vpn/amneziawg-go/v3/tun/tuntest"
	"golang.org/x/crypto/curve25519"

	"github.com/samosvalishe/free-turn-proxy/internal/config"
	"github.com/samosvalishe/free-turn-proxy/internal/logx"
	"github.com/samosvalishe/free-turn-proxy/internal/netconn"
	"github.com/samosvalishe/free-turn-proxy/internal/tunnel"
	"github.com/samosvalishe/free-turn-proxy/internal/tunnel/bind"
)

func wgKeys(t *testing.T) (priv, pub tunnel.Key) {
	t.Helper()
	if _, err := rand.Read(priv[:]); err != nil {
		t.Fatal(err)
	}
	priv[0] &= 248
	priv[31] = priv[31]&127 | 64
	p, err := curve25519.X25519(priv[:], curve25519.Basepoint)
	if err != nil {
		t.Fatal(err)
	}
	copy(pub[:], p)
	return
}

// TestWireGuardOverTelemostLive - путь Android целиком, кроме VpnService: userspace
// WireGuard приложения -> SinglePeerBind -> пайп -> сессия telemost -> встреча ->
// сервер (бинарь с -connect 127.0.0.1:WG_E2E_PORT) -> WireGuard-сервер теста.
// Сервер запускается отдельно; ссылка и порт - из окружения. TELEMOST_LINK=direct -
// тот же WireGuard без Телемоста (пайп прямо в UDP-порт), для сравнения.
func TestWireGuardOverTelemostLive(t *testing.T) {
	link, port := os.Getenv("TELEMOST_LINK"), os.Getenv("WG_E2E_PORT")
	if link == "" || port == "" {
		t.Skip("set TELEMOST_LINK and WG_E2E_PORT")
	}
	cPriv, cPub := wgKeys(t)
	sPriv, sPub := wgKeys(t)
	cliIP, srvIP := netip.MustParseAddr("10.9.0.2"), netip.MustParseAddr("10.9.0.1")
	quiet := device.NewLogger(device.LogLevelError, "")

	// WireGuard-сервер (как ft-wg0 на VPS).
	sTun := tuntest.NewChannelTUN()
	sDev := device.NewDevice(sTun.TUN(), conn.NewDefaultBind(), quiet)
	defer sDev.Close()
	if err := sDev.IpcSet(fmt.Sprintf("private_key=%s\nlisten_port=%s\npublic_key=%s\nallowed_ip=%s/32\n",
		hex.EncodeToString(sPriv[:]), port, hex.EncodeToString(cPub[:]), cliIP)); err != nil {
		t.Fatal(err)
	}
	if err := sDev.Up(); err != nil {
		t.Fatal(err)
	}
	// "Интернет" за сервером: на каждый пакет от клиента - ответ.
	go func() {
		for p := range sTun.Inbound {
			if len(p) >= 20 {
				sTun.Outbound <- tuntest.Ping(cliIP, srvIP)
			}
		}
	}()

	// Клиент - ровно как mobile.buildTunnel + session с LocalPipe.
	cfg, err := config.ParseClient([]string{
		"-peer", "127.0.0.1:56089", "-links", link, "-provider", "telemost",
		"-obf-profile", "rtpopus3", "-obf-key", strings.Repeat("00", 32),
		"-platform", "mobile", "-client-id", "wg-e2e",
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	deviceSide, relaySide := netconn.PacketPipe(1280+512, 0)
	s, err := New(cfg, Deps{Logger: logx.New(true), LocalPipe: relaySide, Options: Options{Traffic: true}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	if link == "direct" {
		// Без Телемоста: пайп напрямую в UDP-порт WireGuard-сервера.
		uc, uerr := net.Dial("udp", "127.0.0.1:"+port)
		if uerr != nil {
			t.Fatal(uerr)
		}
		go func() {
			b := make([]byte, 2048)
			for {
				n, _, e := relaySide.ReadFrom(b)
				if e != nil {
					return
				}
				_, _ = uc.Write(b[:n])
			}
		}()
		go func() {
			b := make([]byte, 2048)
			for {
				n, e := uc.Read(b)
				if e != nil {
					return
				}
				_, _ = relaySide.WriteTo(b[:n], nil)
			}
		}()
	} else {
		go func() { _ = s.Run(ctx) }()
	}

	cTun := tuntest.NewChannelTUN()
	b := bind.NewSinglePeerBind(deviceSide)
	cDev := device.NewDevice(cTun.TUN(), b, quiet)
	defer cDev.Close()
	uapi, err := tunnel.UAPI(&tunnel.Config{
		PrivateKey: cPriv, MTU: 1280,
		Peers: []tunnel.Peer{{PublicKey: sPub, AllowedIPs: []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cDev.IpcSet(uapi); err != nil {
		t.Fatal(err)
	}
	if err := cDev.Up(); err != nil {
		t.Fatal(err)
	}

	// Приложения шлют пакет каждые 500 мс; ждём 20 ответов.
	go func() {
		for ctx.Err() == nil {
			select {
			case cTun.Outbound <- tuntest.Ping(srvIP, cliIP):
			case <-ctx.Done():
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
	got := 0
	deadline := time.After(120 * time.Second)
	for got < 20 {
		select {
		case <-cTun.Inbound:
			got++
		case <-deadline:
			hs, _ := sDev.IpcGet()
			t.Fatalf("через WireGuard вернулось %d из 20; рукопожатие сервера: %s; статус %+v",
				got, grepLine(hs, "last_handshake_time_sec"), s.Snapshot())
		}
	}
	hs, _ := sDev.IpcGet()
	t.Logf("WG OK: %d ответов через WireGuard поверх Телемоста; рукопожатие сервера %s; статус %+v",
		got, grepLine(hs, "last_handshake_time_sec"), s.Snapshot())
}

func grepLine(s, key string) string {
	for _, l := range strings.Split(s, "\n") {
		if strings.HasPrefix(l, key+"=") {
			return l
		}
	}
	return key + "=?"
}
