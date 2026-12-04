package telemost

import (
	"bytes"
	"context"
	"crypto/rand"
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

// TestGoloomDataRelayLive: два участника в одной встрече обмениваются датаграммами через
// SFU Телемоста - маленькой и большой (нарезка на фрагменты), в обе стороны.
// TELEMOST_LINK=https://telemost.yandex.ru/j/<code> go test -run GoloomDataRelayLive -v ./internal/provider/telemost/
func TestGoloomDataRelayLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	a, err := JoinGoloom(ctx, nil, link, "A")
	if err != nil {
		t.Fatalf("join A: %v", err)
	}
	defer a.Close()
	b, err := JoinGoloom(ctx, nil, link, "B")
	if err != nil {
		t.Fatalf("join B: %v", err)
	}
	defer b.Close()

	small := []byte("freeturn-over-telemost")
	large := make([]byte, 7000) // > goloomMaxFragData: проверяем сборку из фрагментов
	_, _ = rand.Read(large)

	// A шлёт оба сообщения повторно (RTP теряет пакеты - шлём, пока B не получит).
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		tk := time.NewTicker(60 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				_, _ = a.Write(small)
				_, _ = a.Write(large)
			}
		}
	}()

	gotSmall, gotLarge := false, false
	b.SetReadDeadline(time.Now().Add(50 * time.Second))
	buf := make([]byte, 65536)
	for !(gotSmall && gotLarge) {
		n, rerr := b.Read(buf)
		if rerr != nil {
			t.Fatalf("B read (small=%v large=%v): %v", gotSmall, gotLarge, rerr)
		}
		switch {
		case n == len(small) && bytes.Equal(buf[:n], small):
			gotSmall = true
		case n == len(large) && bytes.Equal(buf[:n], large):
			gotLarge = true
		}
	}
	t.Log("DATA RELAY OK — малая и большая датаграммы дошли через SFU")
}
