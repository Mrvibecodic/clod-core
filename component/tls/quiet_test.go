package tls

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/tls"
	utls "github.com/metacubex/utls"
)

type wireConn struct {
	*net.TCPConn
	mu   sync.Mutex
	wire []byte
}

func (c *wireConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.wire = append(c.wire, b...)
	c.mu.Unlock()
	return c.TCPConn.Write(b)
}

func (c *wireConn) records(from int) (lengths []int, end int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for b := c.wire[from:]; len(b) > 0; {
		n := int(binary.BigEndian.Uint16(b[3:]))
		lengths = append(lengths, n)
		b = b[5+n:]
	}
	return lengths, len(c.wire)
}

func tcpPair(t *testing.T) (client, server *net.TCPConn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	s, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		_ = s.Close()
	})
	deadline := time.Now().Add(20 * time.Second)
	_ = c.SetDeadline(deadline)
	_ = s.SetDeadline(deadline)
	return c.(*net.TCPConn), s.(*net.TCPConn)
}

func quietTestConn(t *testing.T, name string) (*UConn, *wireConn, *tls.Conn) {
	t.Helper()
	return quietTestConnOver(t, name, func(c *wireConn) net.Conn { return c })
}

func quietTestConnOver(t *testing.T, name string, wrap func(*wireConn) net.Conn) (*UConn, *wireConn, *tls.Conn) {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	client, server := tcpPair(t)
	tlsServer := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{pair}, SessionTicketsDisabled: true})
	raw := &wireConn{TCPConn: client}
	fingerprint, ok := GetFingerprint(name)
	if !ok {
		t.Fatalf("no fingerprint %s", name)
	}
	conn := UClient(wrap(raw), &utls.Config{ServerName: "example.com", InsecureSkipVerify: true}, fingerprint)
	QuietClose(conn, fingerprint)
	done := make(chan error, 1)
	go func() { done <- tlsServer.HandshakeContext(context.Background()) }()
	if err := conn.HandshakeContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return conn, raw, tlsServer
}

var quietTestFingerprints = map[string]bool{
	"chrome": true, "chrome120": true, "edge": true, "firefox": false, "safari": false, "ios": false, "randomized": false,
}

func TestQuietCloseSendsNoAlert(t *testing.T) {
	for name, quiet := range quietTestFingerprints {
		t.Run(name, func(t *testing.T) {
			conn, raw, server := quietTestConn(t, name)
			if _, err := conn.Write([]byte("data")); err != nil {
				t.Fatal(err)
			}
			_, sent := raw.records(0)
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(server)
			if string(got) != "data" || err != nil {
				t.Fatalf("got %q, %v", got, err)
			}
			if alerts, _ := raw.records(sent); (len(alerts) == 0) != quiet {
				t.Fatalf("got %v", alerts)
			}
			if _, err := conn.Write([]byte("late")); err != net.ErrClosed {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestQuietHalfCloseKeepsTheReply(t *testing.T) {
	for name, quiet := range quietTestFingerprints {
		t.Run(name, func(t *testing.T) {
			conn, raw, server := quietTestConn(t, name)
			app, inbound := tcpPair(t)
			_, sent := raw.records(0)
			relayed := make(chan struct{})
			go func() {
				defer close(relayed)
				N.Relay(inbound, conn)
			}()
			if _, err := app.Write([]byte("request")); err != nil {
				t.Fatal(err)
			}
			if err := app.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(server)
			if string(got) != "request" || err != nil {
				t.Fatalf("got %q, %v", got, err)
			}
			records, _ := raw.records(sent)
			if quiet && len(records) != 1 || !quiet && len(records) != 2 {
				t.Fatalf("got %v", records)
			}
			reply := make([]byte, 1<<20)
			go func() {
				time.Sleep(50 * time.Millisecond)
				_, _ = server.Write(reply)
				_ = server.Close()
			}()
			if got, err := io.ReadAll(app); len(got) != len(reply) || err != nil {
				t.Fatalf("got %d, %v", len(got), err)
			}
			<-relayed
		})
	}
}

type tunnelConn struct{ raw *wireConn }

func (c tunnelConn) Read(b []byte) (int, error)         { return c.raw.Read(b) }
func (c tunnelConn) Write(b []byte) (int, error)        { return c.raw.Write(b) }
func (c tunnelConn) Close() error                       { return c.raw.Close() }
func (c tunnelConn) LocalAddr() net.Addr                { return c.raw.LocalAddr() }
func (c tunnelConn) RemoteAddr() net.Addr               { return c.raw.RemoteAddr() }
func (c tunnelConn) SetDeadline(t time.Time) error      { return c.raw.SetDeadline(t) }
func (c tunnelConn) SetReadDeadline(t time.Time) error  { return c.raw.SetReadDeadline(t) }
func (c tunnelConn) SetWriteDeadline(t time.Time) error { return c.raw.SetWriteDeadline(t) }
func (c tunnelConn) Upstream() any                      { return c.raw }

func TestQuietHalfCloseInsideATunnel(t *testing.T) {
	conn, raw, server := quietTestConnOver(t, "chrome", func(c *wireConn) net.Conn { return tunnelConn{c} })
	app, inbound := tcpPair(t)
	_, sent := raw.records(0)
	go N.Relay(inbound, conn)
	if err := app.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("got %v", err)
	}
	if alerts, _ := raw.records(sent); len(alerts) != 1 {
		t.Fatalf("got %v", alerts)
	}
	_ = server.NetConn().SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := server.NetConn().Read(make([]byte, 1)); err == io.EOF {
		t.Fatal("the tunnel was closed")
	}
}

const (
	alpsOld = 17513
	alps    = 17613
)

func TestWebsocketHelloWithoutALPS(t *testing.T) {
	for _, name := range []string{"chrome", "chrome120", "edge", "firefox", "safari"} {
		for _, extension := range builtHello(t, name, websocketHello).extensions {
			if extension.id == alpsOld || extension.id == alps {
				t.Fatalf("%s: extension %d", name, extension.id)
			}
		}
	}
	found := false
	for _, extension := range builtHello(t, "chrome", (*UConn).BuildHandshakeState).extensions {
		found = found || extension.id == alps
	}
	if !found {
		t.Fatal("the hello for h2 lost the extension")
	}
}
