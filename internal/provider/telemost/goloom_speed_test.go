package telemost

import (
	"context"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// TestGoloomSpeedLive: пропускная способность WG-размерными пакетами (1340 Б), равномерно,
// по 8 с на ступень, в обе стороны.
// TELEMOST_LINK=... [SPEED_PERF=fast] go test -run GoloomSpeedLive -v ./internal/provider/telemost/
func TestGoloomSpeedLive(t *testing.T) {
	link := telemostLinkEnv(t)
	size := 1340
	if v, _ := strconv.Atoi(os.Getenv("SPEED_SIZE")); v > 0 {
		size = v
	}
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
	cli.SetPerf(os.Getenv("SPEED_PERF")) // eco | balanced | fast
	go func() {
		for ctx.Err() == nil {
			_, _ = cli.Write([]byte("hello"))
			time.Sleep(100 * time.Millisecond)
			if srv.stats.accepted.Load() > 20 {
				return
			}
		}
	}()
	time.AfterFunc(59*time.Second, func() { t.Logf("клиент через 59 с: %s", cli.Stats()) })
	pc := acceptWithin(t, srv, 60*time.Second)
	time.Sleep(10 * time.Second)

	var up, down atomic.Int64
	go func() {
		b := make([]byte, 2048)
		for {
			n, _, e := pc.ReadFrom(b)
			if e != nil {
				return
			}
			if n == size {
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
			if n == size {
				down.Add(1)
			}
		}
	}()
	pkt := make([]byte, size)
	run := func(dir string, mbps float64, send func()) {
		pps := mbps * 1e6 / 8 / float64(size)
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
			100*float64(got)/float64(sent), float64(got)*float64(size)*8/8/1e6)
	}
	steps := []float64{0.5, 1, 2, 4, 8}
	if os.Getenv("SPEED_HIGH") == "1" { // ступени до 25 Мбит/с
		steps = []float64{4, 8, 16, 25}
	}
	for _, m := range steps {
		run("клиент->сервер", m, func() { _, _ = cli.Write(pkt) })
	}
	for _, m := range steps {
		run("сервер->клиент", m, func() { _, _ = pc.WriteTo(pkt, nil) })
	}
	t.Logf("сервер: %s", srv.Stats())
	t.Logf("клиент: %s", cli.Stats())
}

// acceptWithin ждёт клиента не дольше d: иначе тест падает штатно и сессии уходят из
// встречи (по таймауту go test участники остались бы призраками на ~9 минут).
func acceptWithin(t *testing.T, srv *Session, d time.Duration) net.PacketConn {
	t.Helper()
	type res struct {
		pc  net.PacketConn
		err error
	}
	ch := make(chan res, 1)
	go func() { pc, err := srv.Accept(); ch <- res{pc, err} }()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.pc
	case <-time.After(d):
		t.Fatalf("сервер не получил клиента за %s: %s", d, srv.Stats())
		return nil
	}
}
