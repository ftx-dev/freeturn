package session

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pion/dtls/v3"
	"github.com/samosvalishe/free-turn-proxy/internal/client/dnsdial"
	"github.com/samosvalishe/free-turn-proxy/internal/clientsdb"
	"github.com/samosvalishe/free-turn-proxy/internal/logx"
	"github.com/samosvalishe/free-turn-proxy/internal/namegen"
	"github.com/samosvalishe/free-turn-proxy/internal/provider/telemost"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/dtlsdial"
)

// goloomHandshakeTimeout: вход во встречу + ICE + DTLS-рукопожатие поверх SFU дольше
// обычного UDP-хендшейка (нужно дождаться connected у publisher и subscriber).
const goloomHandshakeTimeout = 60 * time.Second

// runGoloom - транспорт для provider=telemost: клиент входит участником во встречу и
// туннелирует DTLS поверх goloom SFU вместо TURN (TURN Телемоста блокирует relay).
// v1: режим UDP (WireGuard), одна встреча = один сервер.
func (s *Session) runGoloom(ctx context.Context) error {
	log := s.deps.Logger
	var link string
	if len(s.cfg.VK.Links) > 0 {
		link = strings.TrimSpace(s.cfg.VK.Links[0])
	}
	if link == "" {
		return errors.New("telemost: пустая ссылка на встречу")
	}
	if s.cfg.Proxy.Mode == "tcp" {
		return errors.New("telemost: режим tcp пока не поддержан, используйте udp")
	}

	local, err := s.localConn(ctx)
	if err != nil {
		return err
	}
	if s.deps.LocalPipe == nil {
		defer func() { _ = local.Close() }()
	}

	var appAddr atomic.Pointer[net.Addr]
	var curConn atomic.Pointer[dtls.Conn]
	var c goloomCounters
	go c.report(ctx, log)

	// Единственный читатель локального сокета (приложение/WireGuard): шлёт датаграммы в
	// текущее соединение. Живёт всё время сессии, переживает переподключения.
	go func() {
		buf := make([]byte, 65535)
		for {
			n, addr, rerr := local.ReadFrom(buf)
			if rerr != nil {
				return
			}
			a := addr
			appAddr.Store(&a)
			c.fromApp.Add(1)
			if dc := curConn.Load(); dc != nil {
				if _, werr := dc.Write(buf[:n]); werr == nil {
					c.toSrv.Add(1)
					if st := s.trafficStats(); st != nil {
						st.AddTx(n)
					}
				}
			}
		}
	}()

	cert, err := dtlsdial.GenerateSelfSignedCert()
	if err != nil {
		return err
	}

	log.Infof("telemost: транспорт поверх goloom, встреча %s", link)
	for ctx.Err() == nil {
		attemptErr := s.goloomAttempt(ctx, link, cert, local, &appAddr, &curConn, &c)
		s.connected.Store(0)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warnf("telemost: %v; переподключение", attemptErr)
		s.setStatus(PhaseConnecting, 0, "")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.reconnectCh:
		case <-time.After(2 * time.Second):
		}
	}
	return ctx.Err()
}

func (s *Session) goloomAttempt(ctx context.Context, link string, cert tls.Certificate, local net.PacketConn, appAddr *atomic.Pointer[net.Addr], curConn *atomic.Pointer[dtls.Conn], c *goloomCounters) error {
	log := s.deps.Logger
	// HTTP/ws встречи - через защищённый dialer приложения, иначе на Android они уходят в
	// сам VPN-туннель и висят до таймаута.
	jar, _ := cookiejar.New(nil)
	dialer := dnsdial.AppDialer(s.cfg.DNS.Mode)
	hc := &http.Client{Jar: jar, Timeout: 20 * time.Second, Transport: &http.Transport{DialContext: dialer.DialContext}}
	sess, err := telemost.JoinGoloom(ctx, hc, link, namegen.Generate())
	if err != nil {
		return fmt.Errorf("join: %w", err)
	}
	defer sess.Close()
	c.sess.Store(sess)
	sess.SetPerf(s.cfg.VK.TelemostPerf)

	conn, err := dtls.ClientWithOptions(sess, sess.RemoteAddr(),
		dtls.WithCertificates(cert),
		dtls.WithInsecureSkipVerify(true),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
		dtls.WithCipherSuites(dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
		dtls.WithConnectionIDGenerator(dtls.OnlySendCIDGenerator()),
		// Повторы потерянных датаграмм приходят с опозданием на сотню записей.
		dtls.WithReplayProtectionWindow(telemost.ReplayWindow),
	)
	if err != nil {
		return fmt.Errorf("dtls: %w", err)
	}
	defer func() { _ = conn.Close() }()

	hctx, cancel := context.WithTimeout(ctx, goloomHandshakeTimeout)
	defer cancel()
	if err := conn.HandshakeContext(hctx); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	if err := clientsdb.WriteClientID(hctx, conn, s.cfg.ClientID, clientsdb.ModeUDP); err != nil {
		return fmt.Errorf("client id: %w", err)
	}

	curConn.Store(conn)
	defer curConn.Store(nil)
	s.connected.Store(1)
	s.setStatus(PhaseConnected, 1, "")
	log.Infof("telemost: туннель поднят")

	// server -> приложение
	buf := make([]byte, 65535)
	for {
		n, rerr := conn.Read(buf)
		if rerr != nil {
			return fmt.Errorf("read: %w", rerr)
		}
		c.fromSrv.Add(1)
		if st := s.trafficStats(); st != nil {
			st.AddRx(n)
		}
		if a := appAddr.Load(); a != nil {
			if _, werr := local.WriteTo(buf[:n], *a); werr == nil {
				c.toApp.Add(1)
			}
		}
	}
}

// goloomCounters - датаграммы на каждом участке моста: по ним видно, где теряется трафик.
type goloomCounters struct {
	fromApp, toSrv, fromSrv, toApp atomic.Uint64
	sess                           atomic.Pointer[telemost.Session]
}

func (c *goloomCounters) report(ctx context.Context, log logx.Logger) {
	t := time.NewTicker(20 * time.Second)
	defer t.Stop()
	var last [4]uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cur := [4]uint64{c.fromApp.Load(), c.toSrv.Load(), c.fromSrv.Load(), c.toApp.Load()}
			if cur != last {
				recv := ""
				if ss := c.sess.Load(); ss != nil {
					recv = "; приём встречи: " + ss.Stats()
				}
				log.Infof("telemost: из туннеля %d -> на сервер %d; с сервера %d -> в туннель %d%s", cur[0], cur[1], cur[2], cur[3], recv)
				last = cur
			}
		}
	}
}
