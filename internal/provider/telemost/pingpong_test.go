package telemost

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestGoloomPingPongLive: обе стороны молчат, как WireGuard до рукопожатия: клиент шлёт
// 148 Б раз в 5 с, сервер отвечает 92 Б на каждую.
// TELEMOST_LINK=... go test -run GoloomPingPongLive -v ./internal/provider/telemost/
func TestGoloomPingPongLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	srv, err := ListenGoloom(ctx, nil, link, "S")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli, err := JoinGoloom(ctx, nil, link, "C")
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	go func() {
		pc, aerr := srv.Accept()
		if aerr != nil {
			return
		}
		b := make([]byte, 2048)
		for {
			if _, _, e := pc.ReadFrom(b); e != nil {
				return
			}
			_, _ = pc.WriteTo(make([]byte, 92), nil)
		}
	}()
	got := make(chan struct{}, 64)
	var lastSent atomic.Int64
	go func() {
		b := make([]byte, 2048)
		for {
			if _, e := cli.Read(b); e != nil {
				return
			}
			t.Logf("ответ через %v после последней отправки", time.Since(time.Unix(0, lastSent.Load())).Round(time.Millisecond))
			got <- struct{}{}
		}
	}()
	sent, recv := 0, 0
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	end := time.After(100 * time.Second)
	for {
		select {
		case <-tick.C:
			lastSent.Store(time.Now().UnixNano())
			_, _ = cli.Write(make([]byte, 148))
			sent++
		case <-got:
			recv++
		case <-end:
			t.Logf("пинг-понг раз в 5 с: отправлено %d, ответов %d; сервер: %s; клиент: %s", sent, recv, srv.Stats(), cli.Stats())
			if recv*10 < sent*7 {
				t.Fatalf("ответы теряются: %d/%d", recv, sent)
			}
			return
		}
	}
}
