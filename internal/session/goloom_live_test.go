package session

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/samosvalishe/free-turn-proxy/internal/config"
	"github.com/samosvalishe/free-turn-proxy/internal/logx"
	"github.com/samosvalishe/free-turn-proxy/internal/netconn"
)

// TestGoloomPipeLive: клиент как в приложении - туннельный режим (LocalPipe вместо
// UDP-сокета), конфиг из командной строки телефона. Сервер поднимается отдельно
// (бинарь с -telemost-link и эхо-бэкендом), его адрес в тесте не нужен.
// TELEMOST_LINK=... TELEMOST_CLIENT_ID=... go test -run GoloomPipeLive -v ./internal/session/
func TestGoloomPipeLive(t *testing.T) {
	link, id := os.Getenv("TELEMOST_LINK"), os.Getenv("TELEMOST_CLIENT_ID")
	if link == "" || id == "" {
		t.Skip("set TELEMOST_LINK and TELEMOST_CLIENT_ID")
	}
	cfg, err := config.ParseClient([]string{
		"-peer", "127.0.0.1:56089", "-links", link, "-provider", "telemost",
		// Профиль обфускации как у приложения: Телемост его не применяет, ключ - любой.
		"-obf-profile", "rtpopus3", "-obf-key", strings.Repeat("00", 32),
		"-platform", "mobile", "-client-id", id,
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	relaySide, appSide := netconn.PacketPipe(0, 0)
	s, err := New(cfg, Deps{Logger: logx.New(true), LocalPipe: relaySide, Options: Options{Traffic: true}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	// "WireGuard": пакет каждые 200 мс, ждём эхо.
	go func() {
		for ctx.Err() == nil {
			_, _ = appSide.WriteTo(bytes.Repeat([]byte{0xab}, 148), nil)
			time.Sleep(200 * time.Millisecond)
		}
	}()
	buf := make([]byte, 2048)
	got := 0
	_ = appSide.SetReadDeadline(time.Now().Add(90 * time.Second))
	for got < 50 {
		n, _, rerr := appSide.ReadFrom(buf)
		if rerr != nil {
			t.Fatalf("эхо через pipe: %d получено, ошибка %v; статус %+v", got, rerr, s.Snapshot())
		}
		if n == 148 {
			got++
		}
	}
	t.Logf("PIPE OK: %d эхо-пакетов через LocalPipe и Телемост; статус %+v", got, s.Snapshot())
}
