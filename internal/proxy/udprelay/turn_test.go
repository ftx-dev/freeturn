package udprelay

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/dtls/v3"
	"github.com/pion/turn/v5"
	"github.com/samosvalishe/free-turn-proxy/internal/clientsdb"
	"github.com/samosvalishe/free-turn-proxy/internal/logx"
	"github.com/samosvalishe/free-turn-proxy/internal/proxy/udpserver"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/dtlsdial"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/turndial"
)

func TestRunRelaysDatagramsThroughTURN(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const username, password, clientID = "test-user", "test-password", "test-client"
	loopback := net.ParseIP("127.0.0.1")
	logger := logx.Nop()
	turnConn := listenTestUDP(t)
	allocationDeleted := make(chan struct{}, 1)
	turnServer, err := turn.NewServer(turn.ServerConfig{
		Realm: "test",
		AuthHandler: func(attrs *turn.RequestAttributes) (string, []byte, bool) {
			if attrs.Username != username {
				return "", nil, false
			}
			return username, turn.GenerateAuthKey(username, attrs.Realm, password), true
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            turnConn,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: loopback, Address: loopback.String()},
		}},
		EventHandler: turn.EventHandler{
			OnAllocationDeleted: func(_, _ net.Addr, _, _, _ string) {
				select {
				case allocationDeleted <- struct{}{}:
				default:
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = turnServer.Close() })

	cert, err := dtlsdial.GenerateSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: loopback},
		dtls.WithCertificates(cert),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
		dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
		dtls.WithConnectionIDGenerator(dtls.RandomCIDGenerator(8)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	backend := listenTestUDP(t)
	local := listenTestUDP(t)
	peer := listener.Addr().(*net.UDPAddr)
	relayAddr := make(chan string, 1)
	admitted := make(chan error, 1)
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := listener.Accept()
		if err != nil {
			admitted <- err
			return
		}
		defer func() { _ = conn.Close() }()
		_, data, err := clientsdb.AcceptClientID(conn, func(id string, mode byte) error {
			if id != clientID || mode != clientsdb.ModeUDP {
				return fmt.Errorf("client ID or mode mismatch: %q, %d", id, mode)
			}
			select {
			case addr := <-relayAddr:
				if conn.RemoteAddr().String() != addr {
					return fmt.Errorf("DTLS peer = %s, want TURN relay %s", conn.RemoteAddr(), addr)
				}
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		admitted <- err
		if err == nil {
			udpserver.Handle(ctx, logger, data, backend.LocalAddr().String())
		}
	}()

	params := &Params{
		ClientID: clientID,
		Profile:  "none",
		Dial: func(ctx context.Context, id int) (*turndial.Stream, error) {
			stream, err := DialTURN(ctx, "", "", true, peer, id, func(context.Context, int) (string, string, []string, error) {
				return username, password, []string{turnConn.LocalAddr().String()}, nil
			}, logger)
			if err == nil {
				select {
				case relayAddr <- stream.Relay.LocalAddr().String():
				default:
				}
			}
			return stream, err
		},
	}
	var connected atomic.Int32
	clientDone := make(chan error, 1)
	go func() {
		clientDone <- Run(ctx, &dtlsdial.Dialer{HandshakeTimeout: 5 * time.Second}, NopAuth{}, logger, &connected, nil, params, peer, local, 1)
	}()
	select {
	case err := <-admitted:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("DTLS peer did not admit the TURN client")
	}
	if count := turnServer.AllocationCount(); count != 1 {
		t.Fatalf("TURN allocations = %d, want 1", count)
	}

	app := listenTestUDP(t)
	if _, err := app.WriteTo([]byte("uplink"), local.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	upstream := readTestDatagram(t, backend, "uplink")
	if _, err := backend.WriteTo([]byte("downlink"), upstream); err != nil {
		t.Fatal(err)
	}
	readTestDatagram(t, app, "downlink")

	cancel()
	select {
	case err := <-clientDone:
		if err != nil {
			t.Fatalf("relay shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("relay did not shut down")
	}
	select {
	case <-serverDone:
	case <-time.After(5 * time.Second):
		t.Fatal("DTLS peer did not shut down")
	}
	// Pion sends the deallocation request without waiting for a response.
	select {
	case <-allocationDeleted:
	case <-time.After(5 * time.Second):
		t.Fatal("TURN server did not delete the allocation")
	}
	if count := turnServer.AllocationCount(); count != 0 {
		t.Fatalf("TURN allocations after disconnect = %d, want 0", count)
	}
}

func listenTestUDP(t *testing.T) net.PacketConn {
	t.Helper()
	conn, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readTestDatagram(t *testing.T, conn net.PacketConn, want string) net.Addr {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [256]byte
	n, addr, err := conn.ReadFrom(buf[:])
	if err != nil {
		t.Fatal(err)
	}
	if got := string(buf[:n]); got != want {
		t.Fatalf("datagram = %q, want %q", got, want)
	}
	return addr
}
