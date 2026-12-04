package telemost

import (
	"context"
	"testing"
	"time"

	"github.com/pion/dtls/v3"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/dtlsdial"
)

// TestGoloomDTLSLive: полноценное DTLS-рукопожатие и обмен поверх транспорта Телемоста.
// Проверяет, что многошаговый handshake переживает потери/реордер SFU. Это фундамент
// серверного и клиентского режимов telemost (оба уже работают по dtls поверх PacketConn).
// TELEMOST_LINK=... go test -run GoloomDTLSLive -v ./internal/provider/telemost/
func TestGoloomDTLSLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	srvSess, err := JoinGoloom(ctx, nil, link, "server")
	if err != nil {
		t.Fatalf("join server: %v", err)
	}
	defer srvSess.Close()
	cliSess, err := JoinGoloom(ctx, nil, link, "client")
	if err != nil {
		t.Fatalf("join client: %v", err)
	}
	defer cliSess.Close()

	cert, err := dtlsdial.GenerateSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}

	type res struct {
		conn *dtls.Conn
		err  error
	}
	srvCh := make(chan res, 1)
	go func() {
		c, e := dtls.ServerWithOptions(srvSess, srvSess.RemoteAddr(),
			dtls.WithCertificates(cert),
			dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
			dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
		)
		if e == nil {
			e = c.HandshakeContext(ctx)
		}
		srvCh <- res{c, e}
	}()

	cliCh := make(chan res, 1)
	go func() {
		c, e := dtls.ClientWithOptions(cliSess, cliSess.RemoteAddr(),
			dtls.WithCertificates(cert),
			dtls.WithInsecureSkipVerify(true),
			dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
			dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
		)
		if e == nil {
			e = c.HandshakeContext(ctx)
		}
		cliCh <- res{c, e}
	}()

	sr := <-srvCh
	cr := <-cliCh
	if sr.err != nil {
		t.Fatalf("server handshake: %v", sr.err)
	}
	if cr.err != nil {
		t.Fatalf("client handshake: %v", cr.err)
	}
	defer sr.conn.Close()
	defer cr.conn.Close()
	t.Log("DTLS handshake OK поверх Телемоста")

	// Обмен в обе стороны. Канал best-effort (как UDP): отдельный пакет теряется,
	// поэтому шлём повторно - реальный трафик прокси тоже поток, а не один пакет.
	msg := []byte("hello through telemost")
	resend := func(conn *dtls.Conn) chan struct{} {
		stop := make(chan struct{})
		go func() {
			tk := time.NewTicker(50 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tk.C:
					_, _ = conn.Write(msg)
				}
			}
		}()
		return stop
	}
	readMsg := func(conn *dtls.Conn, who string) {
		buf := make([]byte, 1500)
		_ = conn.SetReadDeadline(time.Now().Add(25 * time.Second))
		for {
			n, err := conn.Read(buf)
			if err != nil {
				t.Fatalf("%s read: %v", who, err)
			}
			if string(buf[:n]) == string(msg) {
				return
			}
		}
	}

	stopC := resend(cr.conn)
	readMsg(sr.conn, "server")
	close(stopC)
	t.Log("клиент -> сервер OK поверх Телемоста")

	stopS := resend(sr.conn)
	readMsg(cr.conn, "client")
	close(stopS)
	t.Log("DTLS эхо прошло в обе стороны поверх Телемоста")
}
