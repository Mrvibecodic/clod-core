package xhttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

// transportGoroutines — горутины, в стеке которых есть HTTP-транспорт или
// XHTTP. Остальное (тестовый раннер, рантайм) счёту не мешает.
func transportGoroutines() (int, string) {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	var leaked strings.Builder
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "leakCheck") || strings.Contains(g, "transportGoroutines") {
			continue
		}
		if strings.Contains(g, "github.com/metacubex/http.") || strings.Contains(g, "mihomo/transport/h2dial.") || strings.Contains(g, "mihomo/transport/xhttp.") {
			n++
			leaked.WriteString(g)
			leaked.WriteString("\n\n")
		}
	}
	return n, leaked.String()
}

// leakCheck ставится первым в тесте: t.Cleanup выполняется в обратном порядке,
// так что проверка идёт после закрытия серверов и транспортов теста.
func leakCheck(t *testing.T) {
	t.Helper()
	base, _ := transportGoroutines()
	t.Cleanup(func() {
		deadline := time.Now().Add(5 * time.Second)
		for {
			n, stacks := transportGoroutines()
			if n <= base {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%d transport goroutines left (baseline %d):\n%s", n, base, stacks)
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
}

func TestCoalesceDialsPassThrough(t *testing.T) {
	if CoalesceDials(nil, "") != nil {
		t.Fatal("nil maker must stay nil")
	}
	dialRaw := func(context.Context) (net.Conn, error) { return nil, errors.New("unused") }
	wrapTLS := func(_ context.Context, c net.Conn, _ bool) (net.Conn, error) { return c, nil }
	for _, alpn := range [][]string{{"http/1.1"}, {"h3"}} {
		rt := CoalesceDials(func() http.RoundTripper { return NewTransport(dialRaw, wrapTLS, nil, alpn, 0, 0, "", nil) }, "")()
		if _, ok := rt.(*h2Transport); ok {
			t.Fatalf("alpn %v transport was wrapped", alpn)
		}
	}
}

// standServer — серверная часть XHTTP по TLS h2 с эхом.
func standServer(t *testing.T, mode string, streams int) string {
	t.Helper()
	handler, err := NewServerHandler(ServerOption{
		Config: Config{Path: "/xhttp", Mode: mode, ScStreamUpServerSecs: "0"},
		ConnHandler: func(conn net.Conn) {
			defer conn.Close()
			io.Copy(conn, conn)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(handler)
	srv.EnableHTTP2 = true
	srv.Config.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: streams}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

// standClient собирает клиента XHTTP так же, как vless.go, и считает его соединения.
func standClient(t *testing.T, addr, mode string, reuse *ReuseConfig) (client *Client, dials *atomic.Int64) {
	t.Helper()
	dials = new(atomic.Int64)
	client, err := NewClient(&Config{Host: "example.com", Path: "/xhttp", Mode: mode, ReuseConfig: reuse}, func() http.RoundTripper {
		return NewTransport(func(ctx context.Context) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		}, func(ctx context.Context, c net.Conn, _ bool) (net.Conn, error) {
			tc := tls.Client(c, &tls.Config{NextProtos: []string{"h2"}, InsecureSkipVerify: true})
			if err := tc.HandshakeContext(ctx); err != nil {
				return nil, err
			}
			return tc, nil
		}, nil, nil, 0, 0, "", nil)
	}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client, dials
}

// echoSession гоняет size байт через сессию и сверяет SHA-256.
func echoSession(client *Client, timeout time.Duration, size int, seed int) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := client.Dial(ctx)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))
	msg := make([]byte, size)
	for i := range msg {
		msg[i] = byte((i*7 + seed) % 251)
	}
	errc := make(chan error, 1)
	go func() {
		_, err := conn.Write(msg)
		errc <- err
	}()
	h := sha256.New()
	if _, err := io.CopyN(h, conn, int64(size)); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if err := <-errc; err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if want := sha256.Sum256(msg); !bytes.Equal(h.Sum(nil), want[:]) {
		return fmt.Errorf("echo mismatch")
	}
	return nil
}

func sessions(client *Client, n int, timeout time.Duration, size int) (failed int64, firstErr error) {
	var wg sync.WaitGroup
	var fails atomic.Int64
	var once sync.Once
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := echoSession(client, timeout, size, i); err != nil {
				fails.Add(1)
				once.Do(func() { firstErr = err })
			}
		}(i)
	}
	wg.Wait()
	return fails.Load(), firstErr
}

// Рабочий сервер, все режимы: холодный всплеск из 50 сессий открывает ровно
// max-connections соединений, тёплый — ни одного, данные доходят целыми. Без
// reuse-settings соединение на сессию задумано и остаётся.
func TestCoalesceDialsModes(t *testing.T) {
	for _, mode := range []string{"stream-one", "stream-up", "packet-up"} {
		for _, reuse := range []bool{true, false} {
			name := mode + "/reuse"
			if !reuse {
				name = mode + "/noreuse"
			}
			t.Run(name, func(t *testing.T) {
				leakCheck(t)
				var rc *ReuseConfig
				if reuse {
					rc = &ReuseConfig{MaxConnections: "2"}
				}
				client, dials := standClient(t, standServer(t, mode, 0), mode, rc)

				if failed, err := sessions(client, 50, 10*time.Second, 32<<10); failed != 0 {
					t.Fatalf("cold: %d of 50 sessions failed: %v", failed, err)
				}
				cold := dials.Swap(0)
				if failed, err := sessions(client, 50, 10*time.Second, 32<<10); failed != 0 {
					t.Fatalf("warm: %d of 50 sessions failed: %v", failed, err)
				}
				warm := dials.Swap(0)
				if failed, err := sessions(client, 3, 30*time.Second, 4<<20); failed != 0 {
					t.Fatalf("4 MiB: %d of 3 sessions failed: %v", failed, err)
				}
				if reuse {
					if cold != 2 || warm != 0 {
						t.Fatalf("max-connections=2: cold burst opened %d connections, warm %d; want 2 and 0", cold, warm)
					}
				} else if cold < 50 {
					t.Fatalf("without reuse-settings: cold burst opened %d connections, want one for each of 50 sessions", cold)
				}
			})
		}
	}
}

// Загрузки, оборванные посреди передачи, не ломают пул: новые сессии идут
// по тем же соединениям, горутины не остаются.
func TestCoalesceDialsAborts(t *testing.T) {
	leakCheck(t)
	client, dials := standClient(t, standServer(t, "stream-up", 0), "stream-up", &ReuseConfig{MaxConnections: "2"})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := client.Dial(ctx)
			if err != nil {
				return
			}
			conn.SetDeadline(time.Now().Add(5 * time.Second))
			go conn.Write(make([]byte, 8<<20))
			io.CopyN(io.Discard, conn, 256<<10)
			conn.Close()
		}()
	}
	wg.Wait()
	if failed, err := sessions(client, 20, 10*time.Second, 256<<10); failed != 0 {
		t.Fatalf("after aborts: %d of 20 sessions failed: %v", failed, err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("%d connections, want 2", got)
	}
}
