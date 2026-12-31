//go:debug asynctimerchan=0

//go:build go1.25

package gun

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	stdhttp "net/http"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/transport/vmess"

	"golang.org/x/net/http2"
)

// quietConn по команде перестаёт доставлять данные в обе стороны.
type quietConn struct {
	net.Conn
	quiet, closed atomic.Bool
}

func (c *quietConn) wait() {
	for c.quiet.Load() && !c.closed.Load() {
		time.Sleep(100 * time.Millisecond)
	}
}

func (c *quietConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.wait()
	return n, err
}

func (c *quietConn) Write(b []byte) (int, error) {
	c.wait()
	return c.Conn.Write(b)
}

func (c *quietConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

type pipeListener chan net.Conn

func (l pipeListener) Accept() (net.Conn, error) {
	conn, ok := <-l
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (l pipeListener) Close() error {
	close(l)
	return nil
}

func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

type quietStand struct {
	client *Client
	conns  []*quietConn
}

// serveEcho — сервер gRPC, который отвечает тем же, что получил.
func serveEcho(t *testing.T, ln net.Listener) {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	echo := stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		w.(stdhttp.Flusher).Flush()
		b := make([]byte, 64)
		for {
			n, err := r.Body.Read(b)
			if err != nil {
				return
			}
			w.Write(b[:n])
			w.(stdhttp.Flusher).Flush()
		}
	})
	srv := &stdhttp.Server{Handler: echo, TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}}}
	go srv.ServeTLS(ln, "", "")
	t.Cleanup(func() { srv.Close() })
}

func newQuietStand(t *testing.T, pingInterval int) *quietStand {
	s := &quietStand{}
	ln := make(pipeListener)
	serveEcho(t, ln)
	s.client = NewClient(func() *Transport {
		return NewTransport(func(context.Context, string, string) (net.Conn, error) {
			near, far := net.Pipe()
			ln <- far
			conn := &quietConn{Conn: near}
			s.conns = append(s.conns, conn)
			return conn, nil
		}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, NextProtos: []string{"h2"}}, &Config{Host: "example.com", PingInterval: pingInterval})
	}, 1, 0, 0)
	return s
}

func (s *quietStand) open(t *testing.T) net.Conn {
	t.Helper()
	conn, err := s.client.Dial()
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

// release: закрытие ждёт замок, а под ним часы synctest стоят, поэтому сперва
// отпустить запись.
func (s *quietStand) release() {
	s.conns[0].quiet.Store(false)
	time.Sleep(time.Second)
}

func echo(t *testing.T, conn net.Conn) {
	t.Helper()
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
}

func TestNewStreamsLeaveASilentConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newQuietStand(t, 0)
		defer s.client.Close()
		first := s.open(t)
		defer first.Close()
		echo(t, first)
		s.conns[0].quiet.Store(true)
		time.Sleep(11 * time.Second)
		stuck := s.open(t)
		defer stuck.Close()
		defer s.release()
		go stuck.Write([]byte("ping"))
		time.Sleep(25 * time.Second)

		fresh := s.open(t)
		defer fresh.Close()
		defer s.release()
		echo(t, fresh)
		if len(s.conns) != 2 {
			t.Fatalf("got %d connections", len(s.conns))
		}
		time.Sleep(3 * time.Minute)
		s.release()
		echo(t, first)
		if s.conns[0].closed.Load() {
			t.Fatal("the started stream was cut")
		}
	})
}

// Соединение уже отставлено, а его потоки ещё пишут.
func TestSilenceOfAReplacedConnectionLeavesTheNewOne(t *testing.T) {
	for name, replace := range map[string]func(*Client){"Move": (*Client).Move, "Retire": func(c *Client) { c.Retire() }} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newQuietStand(t, 0)
				defer s.client.Close()
				first := s.open(t)
				defer first.Close()
				echo(t, first)
				s.conns[0].quiet.Store(true)
				replace(s.client)
				time.Sleep(11 * time.Second)
				go first.Write([]byte("ping"))
				fresh := s.open(t)
				defer fresh.Close()
				defer s.release()
				for range 10 {
					echo(t, fresh)
					time.Sleep(4 * time.Second)
				}
				last := s.open(t)
				defer last.Close()
				defer s.release()
				echo(t, last)
				if len(s.conns) != 2 {
					t.Fatalf("left a connection that works: got %d connections", len(s.conns))
				}
			})
		})
	}
}

// Отставить больше нельзя — соединение остаётся, а место освободилось — уходит.
func TestLeaveWaitsForRoom(t *testing.T) {
	busy := func(c *Client) *Transport {
		tr := c.newTransportLocked()
		tr.count.Store(1)
		return tr
	}
	c := NewClient(func() *Transport { return NewTransport(nil, nil, &Config{}) }, 1, 0, 0)
	defer c.Close()
	first, second, third := busy(c), busy(c), busy(c)
	c.leave(first)
	c.leave(second)
	c.leave(third)
	if len(c.transports) != 1 || c.transports[0] != third {
		t.Fatalf("got %d connections in use", len(c.transports))
	}
	_ = first.Close()
	for i := 0; i < 50 && len(c.transports) != 0; i++ {
		time.Sleep(100 * time.Millisecond)
		c.leave(third)
	}
	if len(c.transports) != 0 {
		t.Fatal("still opens streams over a silent connection")
	}
}

func TestDeadConnectionIsClosedInTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := &writes{read: make(chan struct{})}
		conn := newFrameConn(raw, "", func() {})
		conn.Write(clientFrames(t, func(f *http2.Framer) { f.WriteSettings() }))
		time.Sleep(time.Hour)
		headers(http2.NewFramer(conn, nil), 1, true)
		time.Sleep(gunPatience - silenceStep)
		if raw.closed.Load() {
			t.Fatal("started requests are cut too early")
		}
		time.Sleep(3 * silenceStep)
		if !raw.closed.Load() {
			t.Fatal("dead connection stays open")
		}
	})
}

// serverSays — чтение по частям того, что прислал сервер.
type serverSays struct {
	writes
	b []byte
}

func (c *serverSays) Read(b []byte) (int, error) {
	n := copy(b, c.b)
	c.b = c.b[n:]
	return n, nil
}

// Серверы на gRPC-Go терпят PING раз в 5 минут и забывают о них, отправив
// заголовки или данные.
func TestPingsAreAsRareAsTheServerWants(t *testing.T) {
	if pingAgain <= 5*time.Minute {
		t.Fatal("the server allows one in 5 minutes")
	}
	for name, tc := range map[string]struct {
		answer func(*http2.Framer)
		often  bool
	}{
		"PONG":          {func(f *http2.Framer) { f.WritePing(true, [8]byte{}) }, false},
		"WINDOW_UPDATE": {func(f *http2.Framer) { f.WriteWindowUpdate(0, 1<<20) }, false},
		"SETTINGS":      {func(f *http2.Framer) { f.WriteSettings(http2.Setting{ID: 1, Val: 1}) }, false},
		"HEADERS":       {func(f *http2.Framer) { headers(f, 1, true) }, true},
		"DATA": {func(f *http2.Framer) {
			f.WritePing(true, [8]byte{})
			f.WriteData(1, false, make([]byte, 5000))
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw := &serverSays{b: clientFrames(t, func(f *http2.Framer) { f.WriteData(1, false, []byte("early")) })[clientPrefaceLen:]}
				conn := newFrameConn(raw, "", func() {})
				conn.Write([]byte(http2.ClientPreface))
				conn.Read(make([]byte, 100))
				f := http2.NewFramer(conn, nil)
				pings := 0
				for i := range uint32(101) {
					raw.all = nil
					headers(f, 2*i+1, true)
					if pinged := slices.Contains(raw.take(), http2.FramePing); pinged {
						if i == 0 {
							t.Fatal("PING with the first request")
						}
						pings++
					}
					raw.b = clientFrames(t, tc.answer)[clientPrefaceLen:]
					for len(raw.b) > 0 {
						conn.Read(make([]byte, 7))
					}
					time.Sleep(12 * time.Second)
				}
				if tc.often && pings != 100 || !tc.often && (pings < 3 || pings > 4) {
					t.Fatalf("%d pings in 20 minutes", pings)
				}
				conn.Close()
			})
		})
	}
}

func TestOwnPingIntervalKeepsTheTimer(t *testing.T) {
	for interval, want := range map[int]time.Duration{3600: time.Hour, -1: 0} {
		synctest.Test(t, func(t *testing.T) {
			s := newQuietStand(t, interval)
			defer s.client.Close()
			conn := s.open(t)
			defer conn.Close()
			defer s.release()
			echo(t, conn)
			tr := s.client.transports[0]
			if got := tr.transport.HTTP2.SendPingTimeout; got != want {
				t.Fatalf("got %v", got)
			}
			s.conns[0].quiet.Store(true)
			time.Sleep(11 * time.Second)
			go conn.Write([]byte("ping"))
			time.Sleep(time.Minute)
			if len(s.client.transports) != 1 {
				t.Fatal("left the connection in spite of ping-interval")
			}
		})
	}
}
