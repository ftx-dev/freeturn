package telemost

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestGoloomSpeedLive: пропускная способность WG-размерными пакетами (1340 Б), равномерно,
// по 8 с на ступень, в обе стороны.
// TELEMOST_LINK=... go test -run GoloomSpeedLive -v ./internal/provider/telemost/
func TestGoloomSpeedLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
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
			_, _ = cli.Write([]byte("hello"))
			time.Sleep(100 * time.Millisecond)
			if srv.stats.accepted.Load() > 20 {
				return
			}
		}
	}()
	pc, err := srv.Accept()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Second)

	var up, down atomic.Int64
	go func() {
		b := make([]byte, 2048)
		for {
			n, _, e := pc.ReadFrom(b)
			if e != nil {
				return
			}
			if n == 1340 {
				up.Add(1)
			}
		}
	}()
	go func() {
		b := make([]byte, 2048)
		for {
			n, e := cli.Read(b)
			if e != nil {
				return
			}
			if n == 1340 {
				down.Add(1)
			}
		}
	}()
	pkt := make([]byte, 1340)
	run := func(dir string, mbps float64, send func()) {
		pps := mbps * 1e6 / 8 / 1340
		gap := time.Duration(float64(time.Second) / pps)
		before := up.Load() + down.Load()
		sent := 0
		end := time.Now().Add(8 * time.Second)
		next := time.Now()
		for time.Now().Before(end) {
			send()
			sent++
			next = next.Add(gap)
			if d := time.Until(next); d > 0 {
				time.Sleep(d)
			}
		}
		time.Sleep(time.Second)
		got := int(up.Load() + down.Load() - before)
		t.Logf("%s %5.1f Мбит/с: дошло %d/%d (%.0f%%) = %.2f Мбит/с", dir, mbps, got, sent,
			100*float64(got)/float64(sent), float64(got)*1340*8/8/1e6)
	}
	for _, m := range []float64{0.5, 1, 2, 4, 8} {
		run("клиент->сервер", m, func() { _, _ = cli.Write(pkt) })
	}
	for _, m := range []float64{0.5, 1, 2, 4, 8} {
		run("сервер->клиент", m, func() { _, _ = pc.WriteTo(pkt, nil) })
	}
	t.Logf("сервер: %s", srv.Stats())
	t.Logf("клиент: %s", cli.Stats())
}
