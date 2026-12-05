package telemost

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// demux (серверная сторона) разводит датаграммы клиентов по адресу отправителя.
func (s *Session) demux() {
	defer close(s.accepts)
	for {
		select {
		case <-s.closed:
			s.pmu.Lock()
			for _, p := range s.peers {
				p.shut()
			}
			s.pmu.Unlock()
			return
		case dg := <-s.in:
			s.pmu.Lock()
			p := s.peers[dg.src]
			if p == nil {
				if len(s.peers) >= goloomMaxPeers {
					s.pmu.Unlock()
					continue
				}
				p = &peerConn{s: s, id: dg.src, in: make(chan []byte, 256), closed: make(chan struct{})}
				select {
				case s.accepts <- p:
					s.peers[dg.src] = p
				default: // Accept не успевает - роняем, клиент повторит рукопожатие
					s.pmu.Unlock()
					continue
				}
			}
			s.pmu.Unlock()
			select {
			case p.in <- dg.b:
			default: // переполнение - роняем (семантика UDP)
			}
		}
	}
}

// Accept ждёт нового клиента встречи (ListenGoloom). Ошибка - сессия закрыта.
func (s *Session) Accept() (net.PacketConn, error) {
	p, ok := <-s.accepts
	if !ok {
		return nil, s.cause
	}
	return p, nil
}

// peerConn - канал сервера с одним клиентом встречи: net.PacketConn для pion/dtls.
type peerConn struct {
	s      *Session
	id     uint32
	in     chan []byte
	closed chan struct{}
	once   sync.Once

	dmu      sync.Mutex
	readDead time.Time

	rx, tx atomic.Uint64
}

// Counts - датаграммы от клиента и к нему (для логов сервера).
func (p *peerConn) Counts() (rx, tx uint64) { return p.rx.Load(), p.tx.Load() }

func (p *peerConn) shut() { p.once.Do(func() { close(p.closed) }) }

// Close отвязывает клиента: следующая его датаграмма придёт через Accept заново.
func (p *peerConn) Close() error {
	p.s.pmu.Lock()
	if p.s.peers[p.id] == p {
		delete(p.s.peers, p.id)
		p.s.arq.forget(p.id)
	}
	p.s.pmu.Unlock()
	p.shut()
	return nil
}

func (p *peerConn) ReadFrom(b []byte) (int, net.Addr, error) {
	p.dmu.Lock()
	dl := p.readDead
	p.dmu.Unlock()
	var timeout <-chan time.Time
	if !dl.IsZero() {
		t := time.NewTimer(time.Until(dl))
		defer t.Stop()
		timeout = t.C
	}
	select {
	case d := <-p.in:
		p.rx.Add(1)
		return copy(b, d), p.LocalAddr(), nil
	case <-timeout:
		return 0, p.LocalAddr(), goloomTimeout{}
	case <-p.closed:
		return 0, p.LocalAddr(), net.ErrClosed
	}
}

func (p *peerConn) WriteTo(b []byte, _ net.Addr) (int, error) {
	select {
	case <-p.closed:
		return 0, net.ErrClosed
	default:
	}
	n, err := p.s.writeTo(b, p.id)
	if err == nil {
		p.tx.Add(1)
	}
	return n, err
}

func (p *peerConn) LocalAddr() net.Addr { return goloomAddr{p.s.room} }

func (p *peerConn) SetDeadline(t time.Time) error { return p.SetReadDeadline(t) }

func (p *peerConn) SetReadDeadline(t time.Time) error {
	p.dmu.Lock()
	p.readDead = t
	p.dmu.Unlock()
	return nil
}

func (p *peerConn) SetWriteDeadline(time.Time) error { return nil }

var _ net.PacketConn = (*peerConn)(nil)
