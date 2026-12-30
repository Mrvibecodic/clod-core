package inbound_test

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"

	"github.com/stretchr/testify/require"
)

// endlessTunnel sends without end to whoever connects.
type endlessTunnel struct{ sent atomic.Int64 }

func (e *endlessTunnel) HandleTCPConn(conn net.Conn, _ *C.Metadata) {
	defer conn.Close()
	block := make([]byte, 32<<10)
	for {
		n, err := conn.Write(block)
		e.sent.Add(int64(n))
		if err != nil {
			return
		}
	}
}

func (e *endlessTunnel) HandleUDPPacket(packet C.UDPPacket, _ *C.Metadata) { packet.Drop() }
func (e *endlessTunnel) NatTable() C.NatTable                              { return nil }

// Downloads nobody reads must not stop the others of the same connection.
func TestStoppedDownloadsLeaveRoom(t *testing.T) {
	const stopped = 12
	base := inbound.BaseOption{NameStr: "in", Listen: "127.0.0.1", Port: "0"}
	users := map[string]string{userUUID: userUUID}
	api := outbound.BasicOption{DialerForAPI: dialer.NewDialer()}
	type nodeOf func(server string, port int) (C.ProxyAdapter, error)

	for name, start := range map[string]func() (C.InboundListener, nodeOf, error){
		"hysteria2": func() (C.InboundListener, nodeOf, error) {
			in, err := inbound.NewHysteria2(&inbound.Hysteria2Option{BaseOption: base, Users: users, Certificate: tlsCertificate, PrivateKey: tlsPrivateKey})
			return in, func(server string, port int) (C.ProxyAdapter, error) {
				return outbound.NewHysteria2(outbound.Hysteria2Option{BasicOption: api, Name: "out", Server: server, Port: port, Password: userUUID, Fingerprint: tlsFingerprint})
			}, err
		},
		"tuic": func() (C.InboundListener, nodeOf, error) {
			in, err := inbound.NewTuic(&inbound.TuicOption{BaseOption: base, Users: users, Certificate: tlsCertificate, PrivateKey: tlsPrivateKey, AuthenticationTimeout: 5000})
			return in, func(server string, port int) (C.ProxyAdapter, error) {
				return outbound.NewTuic(outbound.TuicOption{BasicOption: api, Name: "out", Server: server, Port: port, UUID: userUUID, Password: userUUID, Fingerprint: tlsFingerprint})
			}, err
		},
		"trusttunnel": func() (C.InboundListener, nodeOf, error) {
			in, err := inbound.NewTrustTunnel(&inbound.TrustTunnelOption{BaseOption: base, Users: []inbound.AuthUser{{Username: "test", Password: userUUID}}, Network: []string{"udp"}, Certificate: tlsCertificate, PrivateKey: tlsPrivateKey})
			return in, func(server string, port int) (C.ProxyAdapter, error) {
				return outbound.NewTrustTunnel(outbound.TrustTunnelOption{BasicOption: api, Name: "out", Server: server, Port: port, UserName: "test", Password: userUUID, Fingerprint: tlsFingerprint, Quic: true})
			}, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			in, node, err := start()
			require.NoError(t, err)
			tunnel := &endlessTunnel{}
			require.NoError(t, in.Listen(tunnel))
			defer in.Close()
			addr := netip.MustParseAddrPort(in.Address())
			out, err := node(addr.Addr().String(), int(addr.Port()))
			require.NoError(t, err)
			defer out.Close()

			open := func() net.Conn {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				conn, err := out.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: remoteAddr, DstPort: 80})
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })
				require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
				_, err = conn.Write([]byte("go"))
				require.NoError(t, err)
				return conn
			}
			for i := 0; i < stopped; i++ {
				conn := open()
				_, err := io.CopyN(io.Discard, conn, 8<<20) // the window grows while it is read
				require.NoError(t, err, "download %d", i)
			}
			for before := int64(-1); before != tunnel.sent.Load(); time.Sleep(500 * time.Millisecond) {
				before = tunnel.sent.Load()
			}

			conn := open()
			n, err := io.CopyN(io.Discard, conn, 20<<20)
			require.NoError(t, err, "%d bytes next to %d stopped downloads", n, stopped)
		})
	}
}
