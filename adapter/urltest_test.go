package adapter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
)

// unifiedDelayServer answers the first HEAD on a connection with first and
// every later one with later.
func unifiedDelayServer(t *testing.T, first, later http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewUnstartedServer(nil)
	var conns atomic.Int32
	srv.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, connSeen{}, &atomic.Int32{})
	}
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen := r.Context().Value(connSeen{}).(*atomic.Int32)
		if seen.Add(1) == 1 {
			conns.Add(1)
			first(w, r)
		} else {
			later(w, r)
		}
	})
	srv.Start()
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		if n := conns.Load(); n != 1 {
			t.Errorf("замер открыл %d соединений, а не одно", n)
		}
	})
	return srv.URL + "/generate_204"
}

type connSeen struct{}

func noContent(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func unifiedDelayOn(t *testing.T) {
	saved := UnifiedDelay.Load()
	UnifiedDelay.Store(true)
	t.Cleanup(func() { UnifiedDelay.Store(saved) })
}

// With unified-delay, a second HEAD that never comes leaves the delay of the
// first answer: before, the delay ran on to the timeout and that went into
// the history url-test and fallback choose by (MetaCubeX/mihomo#3612).
func TestAUnifiedDelayWhoseSecondAnswerNeverComesIsTheFirstAnswers(t *testing.T) {
	unifiedDelayOn(t)
	url := unifiedDelayServer(t, noContent,
		func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if delay == 0 || delay >= 500 {
		t.Fatalf("задержка %d мс: в неё вошло ожидание второго ответа", delay)
	}
	if !proxy.AliveForTestUrl(url) || proxy.LastDelayForTestUrl(url) != delay {
		t.Fatalf("история: живой %v, задержка %d, а замер %d мс",
			proxy.AliveForTestUrl(url), proxy.LastDelayForTestUrl(url), delay)
	}
}

// A second HEAD that fails leaves the delay of the first answer too, not the
// time until it failed.
func TestAUnifiedDelayWhoseSecondRequestFailsIsTheFirstAnswers(t *testing.T) {
	unifiedDelayOn(t)
	url := unifiedDelayServer(t, noContent,
		func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(600 * time.Millisecond)
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_ = conn.Close()
		})

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if delay == 0 || delay >= 500 {
		t.Fatalf("задержка %d мс: в неё вошло время до отказа второго запроса", delay)
	}
}

// A second answer that comes is still the delay: unified-delay measures the
// request over a connection already open, without the first answer's time.
func TestAUnifiedDelayWhoseSecondAnswerComesIsTheSecondAnswers(t *testing.T) {
	unifiedDelayOn(t)
	const slow = 500 * time.Millisecond
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(slow)
			noContent(w, r)
		},
		noContent)

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if delay == 0 || time.Duration(delay)*time.Millisecond >= slow {
		t.Fatalf("задержка %d мс: в неё вошёл первый ответ", delay)
	}
}
