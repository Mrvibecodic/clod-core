//go:build !no_naive

package inbound_test

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"

	"github.com/stretchr/testify/require"
)

// switchingDialer hands out connections of the current network. After Leave
// the ones it gave before stay open and silent, as on a phone that has moved
// from one network to another.
type switchingDialer struct {
	C.Dialer
	mu   sync.Mutex
	left chan struct{}
	dead bool
	n    int
}

func (d *switchingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d.mu.Lock()
	d.n++
	left, dead := d.left, d.dead
	d.mu.Unlock()
	if dead {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return &leftConn{Conn: conn, left: left, closed: make(chan struct{})}, nil
}

func (d *switchingDialer) Leave(dead bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	close(d.left)
	d.left = make(chan struct{})
	d.dead = dead
}

func (d *switchingDialer) Dials() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

type leftConn struct {
	net.Conn
	left   chan struct{}
	once   sync.Once
	closed chan struct{}
}

func (c *leftConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	select {
	case <-c.left:
		<-c.closed
		return 0, net.ErrClosed
	default:
		return n, err
	}
}

func (c *leftConn) Write(b []byte) (int, error) {
	select {
	case <-c.left:
		return len(b), nil
	default:
		return c.Conn.Write(b)
	}
}

func (c *leftConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func newNaiveForReset(t *testing.T, protocol string) (*outbound.Naive, *switchingDialer) {
	cert, err := x509.ParseCertificate(tlsConfigCert.Certificate[0])
	require.NoError(t, err)
	cert.DNSNames = []string{"proxy.example"}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, cert.PublicKey, tlsConfigCert.PrivateKey)
	require.NoError(t, err)
	certificate := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))

	options := inbound.NaiveOption{
		BaseOption:  inbound.BaseOption{NameStr: "naive_inbound", Listen: "127.0.0.1", Port: "0"},
		Users:       []inbound.AuthUser{{Username: "test", Password: userUUID}},
		Certificate: certificate,
		PrivateKey:  tlsPrivateKey,
	}
	if protocol == "quic" {
		options.Network = []string{"udp"}
	}
	in, err := inbound.NewNaive(&options)
	require.NoError(t, err)
	tunnel := &TestTunnel{HandleTCPConnFn: func(conn net.Conn, _ *C.Metadata) {
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}}
	require.NoError(t, in.Listen(tunnel))
	t.Cleanup(func() { _ = in.Close() })

	addr, err := netip.ParseAddrPort(in.Address())
	require.NoError(t, err)
	dialer := &switchingDialer{left: make(chan struct{})}
	out, err := outbound.NewNaive(outbound.NaiveOption{
		BasicOption: outbound.BasicOption{DialerForAPI: dialer},
		Name:        "naive_outbound",
		Server:      addr.Addr().String(),
		Port:        int(addr.Port()),
		UserName:    "test",
		Password:    userUUID,
		Protocol:    protocol,
		SNI:         "proxy.example",
		CA:          certificate,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close() })
	return out, dialer
}

func naiveEcho(out *outbound.Naive, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := out.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if _, err = conn.Write([]byte("ping")); err == nil {
		_, err = io.ReadFull(conn, make([]byte, 4))
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func TestNaiveResetNetwork(t *testing.T) {
	for _, protocol := range []string{"https", "quic"} {
		t.Run(protocol, func(t *testing.T) {
			out, dialer := newNaiveForReset(t, protocol)
			old, err := naiveEcho(out, 5*time.Second)
			require.NoError(t, err)
			defer old.Close()
			second, err := naiveEcho(out, 5*time.Second)
			require.NoError(t, err)
			_ = second.Close()
			require.Equal(t, 1, dialer.Dials(), "tunnels of one network share a session")

			dialer.Leave(false)
			if protocol == "https" { // a QUIC session moves to a new port by itself
				_, err = naiveEcho(out, time.Second)
				require.Error(t, err, "the session of the network left behind is silent")
			}

			readErr := make(chan error, 1)
			go func() {
				_, err := old.Read(make([]byte, 1))
				readErr <- err
			}()
			start := time.Now()
			out.ResetNetwork()
			require.Less(t, time.Since(start), time.Second)
			select {
			case err := <-readErr:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("a tunnel of the network left behind is still open")
			}
			fresh, err := naiveEcho(out, 5*time.Second)
			require.NoError(t, err)
			_ = fresh.Close()
		})
	}
}

func TestNaiveResetNetworkReleasesPendingDial(t *testing.T) {
	out, dialer := newNaiveForReset(t, "https")
	dialer.Leave(true)
	done := make(chan error, 1)
	go func() {
		_, err := naiveEcho(out, 30*time.Second)
		done <- err
	}()
	require.Eventually(t, func() bool { return dialer.Dials() > 0 }, 5*time.Second, time.Millisecond)
	start := time.Now()
	out.ResetNetwork()
	require.Less(t, time.Since(start), time.Second)
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the dial of the network left behind is still pending")
	}
	dialer.Leave(false)
	conn, err := naiveEcho(out, 5*time.Second)
	require.NoError(t, err)
	_ = conn.Close()
}

func TestNaiveResetNetworkAfterClose(t *testing.T) {
	out, dialer := newNaiveForReset(t, "https")
	require.NoError(t, out.Close())
	out.ResetNetwork()
	_, err := naiveEcho(out, time.Second)
	require.Error(t, err)
	require.Zero(t, dialer.Dials())
}

func TestNaiveResetNetworkConcurrent(t *testing.T) {
	out, _ := newNaiveForReset(t, "https")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if conn, err := naiveEcho(out, 5*time.Second); err == nil {
					_ = conn.Close()
				}
			}
		}()
	}
	for i := 0; i < 50; i++ {
		out.ResetNetwork()
		time.Sleep(2 * time.Millisecond)
	}
	wg.Wait()
	conn, err := naiveEcho(out, 5*time.Second)
	require.NoError(t, err)
	_ = conn.Close()
}
