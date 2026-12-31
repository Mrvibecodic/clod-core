package xhttp

import (
	"bytes"
	"context"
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

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// В reuse-settings каждый транспорт держит одно соединение: max-connections
// снова ограничивает сокеты.
func TestCoalesceDialsReuseManager(t *testing.T) {
	relay := newStandRelay(t, standServer(t, "stream-one"))
	client := standClient(t, relay.addr(), "stream-one", &ReuseConfig{MaxConnections: "2"}, nil)
	if failed, err := sessions(client, 50, 5*time.Second, 1<<10); failed != 0 {
		t.Fatalf("%d of 50 sessions failed: %v", failed, err)
	}
	if got := relay.accepted.Load(); got != 2 {
		t.Fatalf("max-connections=2 with 50 sessions made %d connections, want 2", got)
	}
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

// Полный путь клиента XHTTP: NewClient (он и ставит склейку) против
// серверной части XHTTP по TLS h2. С max-connections=1 все сессии всех
// режимов идут через одно TCP-соединение, данные доходят без искажений.
func TestCoalesceDialsXHTTPClientModes(t *testing.T) {
	for _, mode := range []string{"stream-one", "stream-up", "packet-up"} {
		t.Run(mode, func(t *testing.T) {
			leakCheck(t)
			handler, err := NewServerHandler(ServerOption{
				// Паддинг stream-up спит между записями по 20-80 с и замечает
				// закрытый поток только после сна: в проверку утечек клиента
				// эта серверная горутина не входит.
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
			srv.StartTLS()
			t.Cleanup(srv.Close)
			addr := srv.Listener.Addr().String()

			var dials atomic.Int64
			makeTransport := func() http.RoundTripper {
				return NewTransport(func(ctx context.Context) (net.Conn, error) {
					dials.Add(1)
					time.Sleep(20 * time.Millisecond)
					return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				}, func(ctx context.Context, c net.Conn, _ bool) (net.Conn, error) {
					tc := tls.Client(c, &tls.Config{NextProtos: []string{"h2"}, InsecureSkipVerify: true})
					return tc, tc.HandshakeContext(ctx)
				}, nil, nil, 0, 0, "", nil)
			}
			client, err := NewClient(&Config{
				Host:        "example.com",
				Path:        "/xhttp",
				Mode:        mode,
				ReuseConfig: &ReuseConfig{MaxConnections: "1"},
			}, makeTransport, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { client.Close() })

			const sessions = 30
			var wg sync.WaitGroup
			errs := make(chan error, sessions)
			for i := 0; i < sessions; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					conn, err := client.Dial(ctx)
					if err != nil {
						errs <- fmt.Errorf("session %d dial: %w", i, err)
						return
					}
					defer conn.Close()
					conn.SetDeadline(time.Now().Add(10 * time.Second))
					msg := bytes.Repeat([]byte(fmt.Sprintf("session-%02d;", i)), 200)
					if _, err := conn.Write(msg); err != nil {
						errs <- fmt.Errorf("session %d write: %w", i, err)
						return
					}
					got := make([]byte, len(msg))
					if _, err := io.ReadFull(conn, got); err != nil {
						errs <- fmt.Errorf("session %d read: %w", i, err)
						return
					}
					if !bytes.Equal(got, msg) {
						errs <- fmt.Errorf("session %d: echo mismatch", i)
					}
				}(i)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			if got := dials.Load(); got != 1 {
				t.Fatalf("%d sessions in %s with max-connections=1 made %d dials, want 1", sessions, mode, got)
			}
		})
	}
}
