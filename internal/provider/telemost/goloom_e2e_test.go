package telemost

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/pion/dtls/v3"
	"github.com/samosvalishe/free-turn-proxy/internal/clientsdb"
	"github.com/samosvalishe/free-turn-proxy/internal/logx"
	"github.com/samosvalishe/free-turn-proxy/internal/proxy/udpserver"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/dtlsdial"
)

// TestGoloomEndToEndLive: полный путь freeturn поверх Телемоста для двух клиентов одного
// сервера - DTLS, Client ID, проксирование UDP на бэкенд и обратно, у каждого своё эхо.
// TELEMOST_LINK=... go test -run GoloomEndToEndLive -v ./internal/provider/telemost/
func TestGoloomEndToEndLive(t *testing.T) {
	link := telemostLinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()

	// Бэкенд: UDP-эхо, куда сервер проксирует трафик клиентов.
	backend, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := backend.ReadFrom(buf)
			if rerr != nil {
				return
			}
			_, _ = backend.WriteTo(buf[:n], addr)
		}
	}()
	backendAddr := backend.LocalAddr().String()

	cert, err := dtlsdial.GenerateSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}

	// Сервер: один вход во встречу, каждый клиент - свой DTLS и прокси (как cmd/server).
	srv, err := ListenGoloom(ctx, nil, link, "Main")
	if err != nil {
		t.Fatalf("server join: %v", err)
	}
	defer srv.Close()
	go func() {
		for {
			pc, aerr := srv.Accept()
			if aerr != nil {
				return
			}
			go func() {
				defer pc.Close()
				conn, derr := dtls.ServerWithOptions(pc, pc.LocalAddr(),
					dtls.WithCertificates(cert),
					dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
					dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
				)
				if derr != nil || conn.HandshakeContext(ctx) != nil {
					return
				}
				_, data, aerr := clientsdb.AcceptClientID(conn, func(string, byte) error { return nil })
				if aerr != nil {
					return
				}
				udpserver.Handle(ctx, logx.Nop(), data, backendAddr)
			}()
		}
	}()

	errs := make(chan error, 2)
	for i := range 2 {
		go func() { errs <- runE2EClient(ctx, t, link, cert, fmt.Sprintf("ping-from-client-%d", i)) }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	t.Log("END-TO-END OK — два клиента одного сервера, у каждого своё эхо через Телемост")
}

func runE2EClient(ctx context.Context, t *testing.T, link string, _ any, msg string) error {
	sess, err := JoinGoloom(ctx, nil, link, "e2e-"+msg[len(msg)-1:])
	if err != nil {
		return fmt.Errorf("join %s: %w", msg, err)
	}
	defer sess.Close()
	conn, err := dtls.ClientWithOptions(sess, sess.RemoteAddr(),
		dtls.WithInsecureSkipVerify(true),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
		dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
	)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("%s handshake: %w", msg, err)
	}
	hs, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := clientsdb.WriteClientID(hs, conn, "e2e", clientsdb.ModeUDP); err != nil {
		return fmt.Errorf("%s client id: %w", msg, err)
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(60 * time.Millisecond):
				_, _ = conn.Write([]byte(msg))
			}
		}
	}()
	buf := make([]byte, 2048)
	_ = conn.SetReadDeadline(time.Now().Add(40 * time.Second))
	for {
		n, rerr := conn.Read(buf)
		if rerr != nil {
			return fmt.Errorf("%s read: %w", msg, rerr)
		}
		if got := string(buf[:n]); got == msg {
			t.Logf("%s: эхо вернулось", msg)
			return nil
		} else if got != "" {
			return fmt.Errorf("%s получил чужие данные %q", msg, got)
		}
	}
}
