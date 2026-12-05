package telemost

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestGoloomSparseLive: редкие датаграммы (как ответы WireGuard на рукопожатие раз в 5 с)
// должны доходить так же, как плотный поток.
// TELEMOST_LINK=... go test -run GoloomSparseLive -v ./internal/provider/telemost/
func TestGoloomSparseLive(t *testing.T) {
	link := telemostLinkEnv(t)
	gap := 5 * time.Second
	if os.Getenv("SPARSE_GAP") != "" {
		gap, _ = time.ParseDuration(os.Getenv("SPARSE_GAP"))
	}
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
		for ctx.Err() == nil {
			_, _ = cli.Write(make([]byte, 148))
			time.Sleep(200 * time.Millisecond)
		}
	}()
	pc, err := srv.Accept()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Second) // дать слотам привязаться
	got := make(chan struct{}, 64)
	go func() {
		b := make([]byte, 2048)
		for {
			if _, e := cli.Read(b); e != nil {
				return
			}
			got <- struct{}{}
		}
	}()
	sent, recv := 0, 0
	end := time.After(70 * time.Second)
	tick := time.NewTicker(gap)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			_, _ = pc.WriteTo(make([]byte, 92), nil)
			sent++
		case <-got:
			recv++
		case <-end:
			t.Logf("редкий поток сервер->клиент (раз в %s): дошло %d из %d", gap, recv, sent)
			if recv*10 < sent*8 {
				t.Fatalf("потеря редких датаграмм: %d/%d", recv, sent)
			}
			return
		}
	}
}
