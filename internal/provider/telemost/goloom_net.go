package telemost

import (
	"context"
	"net"

	"github.com/pion/transport/v5"
	"github.com/pion/transport/v5/stdnet"
	"github.com/samosvalishe/free-turn-proxy/internal/netctl"
)

// protectedNet - сетевой слой pion, у которого каждый сокет проходит netctl.Apply
// (на Android - VpnService.protect): иначе ICE/STUN/TURN встречи уходят в сам туннель.
type protectedNet struct{ *stdnet.Net }

func newProtectedNet() transport.Net {
	// На Android 11+ список интерфейсов закрыт: ошибку игнорируем, host-кандидатов не будет,
	// srflx/relay слушают неуказанный адрес и интерфейсы не требуют.
	n, _ := stdnet.NewNet()
	return protectedNet{n}
}

func (protectedNet) lc() *net.ListenConfig { return &net.ListenConfig{Control: netctl.Apply} }
func (protectedNet) d() *net.Dialer        { return &net.Dialer{Control: netctl.Apply} }

func (n protectedNet) ListenPacket(network, address string) (net.PacketConn, error) {
	return n.lc().ListenPacket(context.Background(), network, address)
}

func (n protectedNet) ListenUDP(network string, laddr *net.UDPAddr) (transport.UDPConn, error) {
	addr := ""
	if laddr != nil {
		addr = laddr.String()
	}
	pc, err := n.lc().ListenPacket(context.Background(), network, addr)
	if err != nil {
		return nil, err
	}
	return pc.(*net.UDPConn), nil
}

func (n protectedNet) Dial(network, address string) (net.Conn, error) {
	return n.d().Dial(network, address)
}

func (n protectedNet) DialUDP(network string, laddr, raddr *net.UDPAddr) (transport.UDPConn, error) {
	d := n.d()
	if laddr != nil {
		d.LocalAddr = laddr
	}
	c, err := d.Dial(network, raddr.String())
	if err != nil {
		return nil, err
	}
	return c.(*net.UDPConn), nil
}

func (n protectedNet) DialTCP(network string, laddr, raddr *net.TCPAddr) (transport.TCPConn, error) {
	d := n.d()
	if laddr != nil {
		d.LocalAddr = laddr
	}
	c, err := d.Dial(network, raddr.String())
	if err != nil {
		return nil, err
	}
	return c.(*net.TCPConn), nil
}

func (n protectedNet) CreateDialer(d *net.Dialer) transport.Dialer {
	c := *d
	c.Control = netctl.Apply
	return n.Net.CreateDialer(&c)
}

func (n protectedNet) CreateListenConfig(lc *net.ListenConfig) transport.ListenConfig {
	c := *lc
	c.Control = netctl.Apply
	return n.Net.CreateListenConfig(&c)
}
