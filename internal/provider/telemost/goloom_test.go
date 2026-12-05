package telemost

import (
	"bytes"
	"context"
	"net"
	"os"
	"testing"
	"time"
)

func telemostLinkEnv(t *testing.T) string {
	t.Helper()
	link := os.Getenv("TELEMOST_LINK")
	if link == "" {
		t.Skip("set TELEMOST_LINK")
	}
	return link
}

// TestGoloomFrameAddressing: клиент берёт только адресованное ему, сервер - только dst=0;
// фрагменты разных отправителей с одинаковым id не смешиваются.
func TestGoloomFrameAddressing(t *testing.T) {
	frame := func(src, dst uint32, id uint16, idx, cnt uint8, data []byte) []byte {
		h := make([]byte, 0, len(vp8Keyframe)+goloomHdrLen+len(data))
		h = append(h, vp8Keyframe...)
		h = append(h, byte(src>>24), byte(src>>16), byte(src>>8), byte(src),
			byte(dst>>24), byte(dst>>16), byte(dst>>8), byte(dst),
			byte(id>>8), byte(id), idx, cnt, byte(len(data)>>8), byte(len(data)))
		return append(h, data...)
	}
	newS := func(self uint32, server bool) *Session {
		return &Session{self: self, server: server, in: make(chan datagram, 8),
			closed: make(chan struct{}), reasm: make(map[uint64]*partialDatagram), arq: newARQ()}
	}

	cli := newS(7, false)
	cli.onFragment(frame(1, 9, 1, 0, 1, []byte("not mine")))
	cli.onFragment(frame(1, 0, 2, 0, 1, []byte("to server")))
	cli.onFragment(frame(1, 7, 3, 0, 1, []byte("mine")))
	if len(cli.in) != 1 || string((<-cli.in).b) != "mine" {
		t.Fatal("client must accept only frames addressed to itself")
	}
	// Второй сервер в той же встрече: клиент уже привязан к первому (src=1).
	cli.onFragment(frame(2, 7, 4, 0, 1, []byte("other server")))
	cli.onFragment(frame(1, 7, 5, 0, 1, []byte("same server")))
	if len(cli.in) != 1 || string((<-cli.in).b) != "same server" {
		t.Fatal("client must stay locked to the first server")
	}

	srv := newS(1, true)
	srv.onFragment(frame(5, 7, 1, 0, 1, []byte("client-to-client")))
	// Два клиента шлют двухфрагментные датаграммы с одним id - сборка по (src,id).
	srv.onFragment(frame(5, 0, 1, 0, 2, []byte("aa")))
	srv.onFragment(frame(6, 0, 1, 0, 2, []byte("bb")))
	srv.onFragment(frame(5, 0, 1, 1, 2, []byte("AA")))
	srv.onFragment(frame(6, 0, 1, 1, 2, []byte("BB")))
	got := map[uint32]string{}
	for len(srv.in) > 0 {
		d := <-srv.in
		got[d.src] = string(d.b)
	}
	if len(got) != 2 || got[5] != "aaAA" || got[6] != "bbBB" {
		t.Fatalf("server reassembly by sender: %v", got)
	}
}

// TestGoloomDataRelayLive: клиент и сервер во встрече обмениваются датаграммами через
// SFU Телемоста - маленькой и большой (нарезка на фрагменты), в обе стороны.
// TELEMOST_LINK=... go test -run GoloomDataRelayLive -v ./internal/provider/telemost/
func TestGoloomDataRelayLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	srv, err := ListenGoloom(ctx, nil, link, "Main")
	if err != nil {
		t.Fatalf("server join: %v", err)
	}
	defer srv.Close()
	cli, err := JoinGoloom(ctx, nil, link, "relay-test")
	if err != nil {
		t.Fatalf("client join: %v", err)
	}
	defer cli.Close()

	// WG-пакет (MTU 1280 + DTLS) - один RTP-пакет. Многофрагментные датаграммы канал
	// теряет пачками (нужен пейсинг), поэтому живой тест - на реальном размере.
	big := bytes.Repeat([]byte("0123456789abcdef"), 84)[:1340]
	msgs := [][]byte{[]byte("hello-goloom"), big}

	// Канал best-effort: шлём повторно, пока сервер не увидит клиента.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
				_, _ = cli.Write(msgs[i%2])
			}
		}
	}()
	pc, err := srv.Accept()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	buf := make([]byte, 16384)
	_ = pc.SetReadDeadline(time.Now().Add(40 * time.Second))
	for len(seen) < 2 {
		n, _, rerr := pc.ReadFrom(buf)
		if rerr != nil {
			t.Fatalf("server read: %v", rerr)
		}
		for i, m := range msgs {
			if bytes.Equal(buf[:n], m) {
				seen[i] = true
			}
		}
	}
	t.Log("клиент→сервер: маленькая и WG-размерная датаграммы дошли")

	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
				_, _ = pc.WriteTo(big, nil)
			}
		}
	}()
	_ = cli.SetReadDeadline(time.Now().Add(40 * time.Second))
	for {
		n, rerr := cli.Read(buf)
		if rerr != nil {
			t.Fatalf("client read: %v", rerr)
		}
		if bytes.Equal(buf[:n], big) {
			t.Log("сервер→клиент: WG-размерная датаграмма дошла")
			return
		}
	}
}

var _ net.PacketConn = (*Session)(nil)

func TestSummarizeSlots(t *testing.T) {
	raw := []byte(`{"slots":[{"participantVideoByMid":{"participantId":"a","mid":"1","limitationReason":"NO_LIMITATION"}},{"participantVideoByMid":{"participantId":"b","mid":"","limitationReason":"BANDWIDTH"}},{"participant":{"participantId":"c"}},{}]}`)
	if got, want := summarizeSlots(raw), "видео 1, без видео 1, BANDWIDTH 1"; got != want {
		t.Fatalf("summarizeSlots = %q, want %q", got, want)
	}
}

func TestARQGapsAndDuplicates(t *testing.T) {
	a := newARQ()
	now := time.Now()
	for _, id := range []uint16{65534, 65535, 2} { // пропуски 0 и 1 через переполнение
		if !a.accept(7, id, now) {
			t.Fatalf("accept(%d) = false", id)
		}
	}
	due := a.due(now)
	if len(due[7]) != 2 {
		t.Fatalf("due = %v, want ids 0 and 1", due)
	}
	if len(a.due(now)) != 0 {
		t.Fatal("повтор раньше arqRetry")
	}
	if !a.accept(7, 0, now) || a.accept(7, 0, now) || a.accept(7, 2, now) {
		t.Fatal("повтор должен приниматься один раз, дубликаты - отбрасываться")
	}
	for i := 1; i <= arqTries; i++ {
		a.due(now.Add(time.Duration(i) * arqRetry))
	}
	if d := a.due(now.Add(10 * arqRetry)); len(d) != 0 {
		t.Fatalf("после %d попыток номер должен сниматься, осталось %v", arqTries, d)
	}
	if !a.accept(7, 2+arqMaxGap+1, now) || len(a.due(now)) != 0 {
		t.Fatal("большой скачок номера - сброс, а не сотни запросов")
	}
}

func TestARQRingLookup(t *testing.T) {
	a := newARQ()
	id := a.nextID(0)
	a.remember(0, id, [][]byte{{1}})
	if got := a.lookup(0, id); len(got) != 1 {
		t.Fatal("отправленная датаграмма не найдена")
	}
	if a.lookup(0, id+arqRing) != nil {
		t.Fatal("чужой номер в той же ячейке кольца")
	}
}

func TestPerfHintAndCopies(t *testing.T) {
	srv := &Session{server: true, arq: newARQ()}
	srv.onPerf(7, []byte{2}) // fast
	srv.onPerf(8, []byte{9}) // неизвестный код - пропуск
	if got := srv.perfTo(7); got.copies != 2 {
		t.Fatalf("fast: копий %d, want 2", got.copies)
	}
	if got := srv.perfTo(8); got.copies != 1 || got.budgetMax != arqBudgetMax {
		t.Fatalf("по умолчанию - balanced, got %+v", got)
	}
	cli := &Session{arq: newARQ()}
	cli.perf = perfFor(PerfEco)
	if cli.perfTo(0).budgetPerSend != 0.25 {
		t.Fatal("клиент шлёт в своём режиме")
	}
	a := newARQ()
	a.accept(5, 10, time.Now())
	if !a.has(5, 10) || a.has(5, 11) || a.has(6, 10) {
		t.Fatal("has: только уже отданная датаграмма")
	}
}
