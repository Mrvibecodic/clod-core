//go:build go1.25

package gun

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/vmess"
)

// Столько потоков разом открывает страница, пока соединения ещё нет или оно
// только что порвалось.
func TestBurstTakesOneConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveEcho(t, ln)
	addr := ln.Addr().String()
	var dials atomic.Int64
	var mu sync.Mutex
	var conns []net.Conn
	client := NewClient(func() *Transport {
		return NewTransport(func(ctx context.Context, _, _ string) (net.Conn, error) {
			dials.Add(1)
			time.Sleep(50 * time.Millisecond)
			conn, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
			if err == nil {
				mu.Lock()
				conns = append(conns, conn)
				mu.Unlock()
			}
			return conn, err
		}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
	}, 1, 0, 0)
	defer client.Close()
	for _, when := range []string{"cold", "after a break"} {
		dials.Store(0)
		var wg sync.WaitGroup
		for range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				conn, err := client.Dial()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
				if _, err = conn.Write([]byte("ping")); err == nil {
					_, err = io.ReadFull(conn, make([]byte, 4))
				}
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if got := dials.Load(); got != 1 {
			t.Fatalf("%s: %d connections", when, got)
		}
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
		time.Sleep(500 * time.Millisecond)
	}
}

// Узел не отвечает: поток кончается ошибкой в срок, и новых попыток нет.
func TestDeadNodeFailsTheStream(t *testing.T) {
	for name, dial := range map[string]DialFn{
		"silent after ClientHello": func(context.Context, string, string) (net.Conn, error) {
			near, far := net.Pipe()
			go io.Copy(io.Discard, far)
			return near, nil
		},
		"lost SYN": func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var dials atomic.Int64
				client := NewClient(func() *Transport {
					return NewTransport(func(ctx context.Context, network, addr string) (net.Conn, error) {
						dials.Add(1)
						return dial(ctx, network, addr)
					}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
				}, 1, 0, 0)
				defer client.Close()
				conn, err := client.Dial()
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				time.Sleep(C.DefaultTLSTimeout + time.Second)
				made := dials.Load()
				time.Sleep(time.Minute)
				if got := dials.Load(); got != made {
					t.Fatalf("%d more dials", got-made)
				}
				if _, err = conn.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("got %v", err)
				}
			})
		})
	}
}

func TestLongStreamOutlivesTheConnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newQuietStand(t, 0)
		defer s.client.Close()
		conn := s.open(t)
		defer conn.Close()
		echo(t, conn)
		time.Sleep(time.Hour)
		echo(t, conn)
	})
}

// Первое рукопожатие повисло или сервер долго думает: потоки, начатые разом,
// всё равно открываются.
func TestSilentHandshakeDoesNotFailTheBurst(t *testing.T) {
	first := func(dial int64) time.Duration {
		if dial == 1 {
			return time.Hour
		}
		return 0
	}
	for name, delay := range map[string]func(dial int64) time.Duration{
		"first hangs":          first,
		"first hangs half way": first,
		"slow server":          func(int64) time.Duration { return 4 * time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(10 * time.Second) // повисшее рукопожатие кончается в свой срок
				ln := make(pipeListener)
				serveEcho(t, ln)
				var dials atomic.Int64
				client := NewClient(func() *Transport {
					return NewTransport(func(context.Context, string, string) (net.Conn, error) {
						wait := delay(dials.Add(1))
						near, far := net.Pipe()
						if wait < time.Minute {
							time.AfterFunc(wait, func() { ln <- far })
						} else if name == "first hangs half way" {
							go func() {
								_, _ = far.Read(make([]byte, 4096))
								_, _ = far.Write([]byte{22, 3, 3, 1, 0, 2})
							}()
						}
						return near, nil
					}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
				}, 1, 0, 0)
				defer client.Close()
				var conns []net.Conn
				for range 32 {
					conn, err := client.Dial()
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					conns = append(conns, conn)
				}
				time.Sleep(C.DefaultTLSTimeout - time.Millisecond)
				for _, conn := range conns {
					echo(t, conn)
				}
				if got := dials.Load(); got != 2 {
					t.Fatalf("%d dials, want 2", got)
				}
			})
		})
	}
}
