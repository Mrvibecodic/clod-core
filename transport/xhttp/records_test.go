package xhttp

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	tlsC "github.com/metacubex/mihomo/component/tls"

	"github.com/metacubex/http"
	"github.com/metacubex/http/http2"
	"github.com/metacubex/http/httptest"
	"github.com/metacubex/tls"
)

type sentFrames struct {
	net.Conn
	mu   sync.Mutex
	wire *bytes.Buffer
}

func (c *sentFrames) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.wire.Write(b)
	c.mu.Unlock()
	return c.Conn.Write(b)
}

func recordTestClient(t *testing.T, mode, browser string, handler func(net.Conn)) (*Client, func() []http2.Frame) {
	t.Helper()
	server, err := NewServerHandler(ServerOption{Config: Config{Path: "/xhttp", Mode: mode}, ConnHandler: handler})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(server)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	sent := &sentFrames{wire: new(bytes.Buffer)}
	makeTransport := func() http.RoundTripper {
		return NewTransport(func(ctx context.Context) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		}, func(ctx context.Context, conn net.Conn, _ bool) (net.Conn, error) {
			tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2"}})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				return nil, err
			}
			sent.Conn = tlsConn
			return sent, nil
		}, nil, []string{"h2"}, 0, 0, browser, nil)
	}
	client, err := NewClient(&Config{Host: "example.com", Path: "/xhttp", Mode: mode, Browser: browser, ReuseConfig: &ReuseConfig{MaxConnections: "1"}}, makeTransport, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, func() (frames []http2.Frame) {
		sent.mu.Lock()
		defer sent.mu.Unlock()
		framer := http2.NewFramer(io.Discard, bytes.NewReader(sent.wire.Bytes()[len(http2.ClientPreface):]))
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				return frames
			}
			switch f := frame.(type) {
			case *http2.DataFrame:
				copied := *f
				frame = &copied
			}
			frames = append(frames, frame)
		}
	}
}

func TestUploadFitsRecords(t *testing.T) {
	const size = 200 * 16384
	payload := make([]byte, size)
	_, _ = rand.Read(payload)
	for _, test := range []struct {
		mode, browser string
		most          uint32
	}{
		{"stream-one", tlsC.Chrome, tlsC.MaxRecord - 9},
		{"stream-up", tlsC.Chrome, tlsC.MaxRecord - 9},
		{"packet-up", tlsC.Chrome, tlsC.MaxRecord - 9},
		{"stream-one", tlsC.Firefox, 16000},
		{"stream-up", tlsC.Firefox, 16000},
		{"packet-up", tlsC.Firefox, 16000},
	} {
		t.Run(test.mode+" "+test.browser, func(t *testing.T) {
			received := make(chan []byte, 1)
			client, frames := recordTestClient(t, test.mode, test.browser, func(conn net.Conn) {
				defer conn.Close()
				got := make([]byte, size)
				n, _ := io.ReadFull(conn, got)
				received <- got[:n]
			})
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			conn, err := client.Dial(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			app, peer := N.Pipe()
			defer app.Close()
			go app.Write(payload)
			relayed := make(chan struct{})
			go func() {
				defer close(relayed)
				N.Relay(peer, conn)
			}()
			select {
			case got := <-received:
				if !bytes.Equal(got, payload) {
					t.Fatalf("got %d bytes", len(got))
				}
				_ = app.Close()
			case <-time.After(20 * time.Second):
				t.Fatal("timeout")
			}
			full, short := 0, 0
			for _, frame := range frames() {
				data, ok := frame.(*http2.DataFrame)
				switch {
				case !ok || data.Length == 0:
				case data.Length > test.most:
					t.Fatalf("got a frame of %d", data.Length)
				case data.Length == test.most:
					full++
				default:
					short++
				}
			}
			if full < 150 || short > 50 {
				t.Fatalf("got %d full and %d short frames", full, short)
			}
			<-relayed
		})
	}
}

func TestDownloadHoldsWindowUpdates(t *testing.T) {
	const size = 16 << 20
	client, frames := recordTestClient(t, "stream-one", tlsC.Chrome, func(conn net.Conn) {
		defer conn.Close()
		_, _ = conn.Write(make([]byte, size))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := client.Dial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if n, err := io.CopyBuffer(onlyWriter{io.Discard}, io.LimitReader(conn, size), make([]byte, 16<<10)); n != size || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}
	updates := 0
	for _, frame := range frames() {
		if _, ok := frame.(*http2.WindowUpdateFrame); ok {
			updates++
		}
	}
	if updates > 80 {
		t.Fatalf("got %d updates", updates)
	}
}

type onlyWriter struct{ io.Writer }

func TestHTTP1PostGoesInOneWrite(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body) }))
	defer server.Close()
	writes := make(chan []byte, 16)
	transport := CoalesceDials(func() http.RoundTripper {
		return NewTransport(func(ctx context.Context) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(ctx, "tcp", server.Listener.Addr().String())
			return writeConn{conn, writes}, err
		}, func(_ context.Context, conn net.Conn, _ bool) (net.Conn, error) { return conn, nil }, nil, []string{"http/1.1"}, 0, 0, "", nil)
	}, "")()
	req, _ := http.NewRequest("POST", "https://example.com/xhttp", nil)
	body := bytes.Repeat([]byte{7}, 500)
	if err := (&Config{Host: "example.com", Path: "/xhttp", Mode: "packet-up"}).FillPacketRequest(req, "session", "0", body); err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if first := <-writes; !bytes.HasSuffix(first, body) {
		t.Fatalf("got a first write of %d bytes without the body", len(first))
	}
}

type writeConn struct {
	net.Conn
	writes chan []byte
}

func (c writeConn) Write(b []byte) (int, error) {
	c.writes <- bytes.Clone(b)
	return c.Conn.Write(b)
}
