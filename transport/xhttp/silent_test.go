//go:debug asynctimerchan=0

//go:build go1.25

package xhttp

import (
	"bytes"
	"context"
	"io"
	"net"
	stdhttp "net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/mihomo/transport/gun"

	"github.com/metacubex/http"
	"golang.org/x/net/http2"
)

// quietConn по команде перестаёт доставлять данные в обе стороны. Запись, как и
// в настоящем соединении, при этом удаётся: данные ждут в буфере.
type quietConn struct {
	net.Conn
	quiet, closed atomic.Bool
	sent          chan []byte
	done          chan struct{}
}

func newQuietConn(conn net.Conn) *quietConn {
	c := &quietConn{Conn: conn, sent: make(chan []byte, 1000), done: make(chan struct{})}
	go func() {
		for {
			select {
			case b := <-c.sent:
				c.wait()
				_, _ = conn.Write(b)
			case <-c.done:
				return
			}
		}
	}()
	return c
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
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	c.sent <- bytes.Clone(b)
	return len(b), nil
}

func (c *quietConn) Close() error {
	if !c.closed.Swap(true) {
		close(c.done)
	}
	return c.Conn.Close()
}

func TestNewSessionsLeaveASilentConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // один на всех: у сервера http2 общий запас каналов
		for _, browser := range []string{"chrome", "firefox"} {
			t.Log(browser)
			leaveASilentConnection(t, browser)
		}
	})
}

func leaveASilentConnection(t *testing.T, browser string) {
	defer time.Sleep(time.Second) // часы synctest идут, только пока идёт тест
	var conns []*quietConn
	var client *Client
	client, err := NewClient(&Config{Host: "example.com", Path: "/", Mode: "stream-one", ReuseConfig: &ReuseConfig{MaxConnections: "1"}}, func() (transport http.RoundTripper) {
		transport = NewTransport(func(context.Context) (net.Conn, error) {
			near, far := net.Pipe()
			go new(http2.Server).ServeConn(far, &http2.ServeConnOpts{Handler: stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
				w.(stdhttp.Flusher).Flush()
				b := make([]byte, 64)
				for {
					n, err := r.Body.Read(b)
					w.Write(b[:n])
					w.(stdhttp.Flusher).Flush()
					if err != nil {
						return
					}
				}
			})})
			conn := newQuietConn(near)
			conns = append(conns, conn)
			return conn, nil
		}, func(_ context.Context, conn net.Conn, _ bool) (net.Conn, error) { return conn, nil }, nil, []string{"h2"}, 0, 0, browser, func() { client.Leave(transport) })
		return transport
	}, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	open := func() net.Conn {
		conn, err := client.Dial(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	echo := func(conn net.Conn) {
		t.Helper()
		if _, err := conn.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
			t.Fatal(err)
		}
	}

	first := open()
	defer first.Close()
	echo(first)
	release := func() { conns[0].quiet.Store(false); time.Sleep(time.Second) }
	conns[0].quiet.Store(true)
	time.Sleep(11 * time.Second)
	stuck := open()
	defer stuck.Close()
	go stuck.Write([]byte("ping"))
	time.Sleep(30 * time.Second)

	fresh := open()
	defer fresh.Close()
	echo(fresh)
	if len(conns) != 2 {
		t.Fatalf("got %d connections", len(conns))
	}
	release()
	echo(first)
	if conns[0].closed.Load() {
		t.Fatal("the started session was cut")
	}

	// Замолкает уже отставленное: новое соединение остаётся в работе.
	conns[0].quiet.Store(true)
	time.Sleep(11 * time.Second)
	go first.Write([]byte("ping"))
	time.Sleep(30 * time.Second)
	last := open()
	defer last.Close()
	echo(last)
	if len(conns) != 2 {
		t.Fatalf("left a connection that works: got %d connections", len(conns))
	}
}

func TestPingsByTimerDoNotMoveSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		defer far.Close()
		go io.Copy(io.Discard, far)
		tr := NewTransport(func(context.Context) (net.Conn, error) { return near, nil },
			func(_ context.Context, conn net.Conn, _ bool) (net.Conn, error) { return conn, nil },
			nil, []string{"h2"}, -1, 0, "chrome", func() { t.Error("told of silence") }).(*http.Transport)
		conn, err := tr.DialTLSContext(context.Background(), "tcp", "example.com:443")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Second)
		conn.Write([]byte(http2.ClientPreface))
		http2.NewFramer(conn, nil).WriteData(1, true, []byte("body"))
		time.Sleep(25 * time.Second)
		conn.Close()
	})
}

// Сколько соединение живёт без запросов: Firefox закрывает его раньше сервера.
func TestIdleConnectionIsClosedAsInFirefox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for browser, want := range map[string]bool{"chrome": false, "firefox": true} {
			var conn *quietConn
			tr := NewTransport(func(context.Context) (net.Conn, error) {
				near, far := net.Pipe()
				go new(http2.Server).ServeConn(far, &http2.ServeConnOpts{Handler: stdhttp.HandlerFunc(func(stdhttp.ResponseWriter, *stdhttp.Request) {})})
				conn = newQuietConn(near)
				return conn, nil
			}, func(_ context.Context, conn net.Conn, _ bool) (net.Conn, error) { return conn, nil }, nil, []string{"h2"}, 0, 0, browser, func() {}).(*http.Transport)
			req, _ := http.NewRequest("GET", "https://example.com/", nil)
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			time.Sleep(gun.FirefoxIdle + time.Second)
			if got := conn.closed.Load(); got != want {
				t.Errorf("%s: closed %v, want %v", browser, got, want)
			}
			tr.CloseIdleConnections()
			time.Sleep(time.Second)
		}
	})
}
