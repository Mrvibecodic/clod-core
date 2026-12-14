package adapter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
)

// unifiedDelayServer answers the first request on a connection with first and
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

func urlTestMethodIs(t *testing.T, method string) {
	saved := URLTestMethod()
	SetURLTestMethod(method)
	t.Cleanup(func() { SetURLTestMethod(saved) })
}

// url-test-method chooses the request of delay tests: HEAD unless it names GET.
func TestDelayTestsSendTheMethodUrlTestMethodNames(t *testing.T) {
	for _, tc := range []struct{ set, want string }{
		{"", http.MethodHead},
		{"get", http.MethodGet},
		{" GET ", http.MethodGet},
		{"head", http.MethodHead},
		{"GTE", http.MethodHead},
	} {
		urlTestMethodIs(t, tc.set)
		var got atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got.Store(r.Method)
			noContent(w, r)
		}))
		proxy := NewProxy(outbound.NewDirect())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := proxy.URLTest(ctx, srv.URL+"/generate_204", nil)
		cancel()
		srv.Close()
		if err != nil {
			t.Fatalf("%q: %v", tc.set, err)
		}
		if got.Load() != tc.want {
			t.Fatalf("url-test-method %q: запрос %v, а не %s", tc.set, got.Load(), tc.want)
		}
	}
}

func bodyOf(size int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, size))
	}
}

func declaredBodyOf(size int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(size))
		bodyOf(size)(w, r)
	}
}

// A GET with unified-delay reads the body of the first answer, so the second
// request goes on the same connection and its answer is the delay.
func TestAGetWithUnifiedDelayAsksAgainOnTheSameConnection(t *testing.T) {
	unifiedDelayOn(t)
	urlTestMethodIs(t, http.MethodGet)
	const slow = 500 * time.Millisecond
	var later atomic.Int32
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(slow)
			declaredBodyOf(probeBodyLimit)(w, r)
		},
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			bodyOf(probeBodyLimit)(w, r)
		})

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if later.Load() != 1 {
		t.Fatalf("второй запрос пришёл %d раз", later.Load())
	}
	if delay == 0 || time.Duration(delay)*time.Millisecond >= slow {
		t.Fatalf("задержка %d мс: в неё вошёл первый ответ", delay)
	}
}

// A GET whose first answer has a body too long to read keeps the delay of the
// first answer, which runs to its headers, and does not ask again: the
// connection is gone with the body.
func TestAGetWithUnifiedDelayAndALongBodyKeepsTheFirstAnswer(t *testing.T) {
	unifiedDelayOn(t)
	urlTestMethodIs(t, http.MethodGet)
	const slow = 500 * time.Millisecond
	var later atomic.Int32
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			time.Sleep(slow)
			bodyOf(probeBodyLimit+1)(w, r)
		},
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			noContent(w, r)
		})

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if later.Load() != 0 {
		t.Fatalf("второй запрос пришёл %d раз по закрытому соединению", later.Load())
	}
	if delay == 0 || time.Duration(delay)*time.Millisecond >= slow || !proxy.AliveForTestUrl(url) {
		t.Fatalf("задержка %d мс (в неё не должно войти тело), живой %v", delay, proxy.AliveForTestUrl(url))
	}
}

// A body that does not come before the test runs out of time leaves the
// delay of the first answer, without a second request.
func TestAGetWithUnifiedDelayWhoseBodyNeverComesKeepsTheFirstAnswer(t *testing.T) {
	unifiedDelayOn(t)
	urlTestMethodIs(t, http.MethodGet)
	var later atomic.Int32
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		},
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			noContent(w, r)
		})

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if later.Load() != 0 {
		t.Fatalf("второй запрос пришёл %d раз", later.Load())
	}
	if delay == 0 || delay >= 500 || !proxy.AliveForTestUrl(url) {
		t.Fatalf("задержка %d мс, живой %v", delay, proxy.AliveForTestUrl(url))
	}
}

// Without unified-delay a GET does not wait for its body.
func TestAGetWithoutUnifiedDelayDoesNotReadTheBody(t *testing.T) {
	urlTestMethodIs(t, http.MethodGet)
	const slow = 500 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		time.Sleep(slow)
		_, _ = w.Write([]byte("tail"))
	}))
	t.Cleanup(srv.Close)

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	if _, err := proxy.URLTest(ctx, srv.URL, nil); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took >= slow {
		t.Fatalf("замер шёл %v: он ждал тело ответа", took)
	}
}

// A GET does not ask for a compressed body, so probeBodyLimit counts the
// bytes that come over the connection.
func TestAGetAsksForTheBodyAsItIs(t *testing.T) {
	urlTestMethodIs(t, http.MethodGet)
	var encoding atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		encoding.Store(r.Header.Get("Accept-Encoding"))
		noContent(w, r)
	}))
	t.Cleanup(srv.Close)

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := proxy.URLTest(ctx, srv.URL, nil); err != nil {
		t.Fatal(err)
	}
	if got := encoding.Load(); got != "" {
		t.Fatalf("запрос просит сжатое тело: Accept-Encoding %q", got)
	}
}

// A HEAD with unified-delay asks again whatever length its answer declares.
func TestAHeadWithUnifiedDelayAsksAgainWhateverTheLength(t *testing.T) {
	unifiedDelayOn(t)
	const slow = 500 * time.Millisecond
	var later atomic.Int32
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(slow)
			w.Header().Set("Content-Length", "1000000")
			w.WriteHeader(http.StatusOK)
		},
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			noContent(w, r)
		})

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delay, err := proxy.URLTest(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if later.Load() != 1 || delay == 0 || time.Duration(delay)*time.Millisecond >= slow {
		t.Fatalf("второй запрос пришёл %d раз, задержка %d мс", later.Load(), delay)
	}
}

// A GET whose answer declares a body longer than probeBodyLimit does not read
// it: no second request can follow.
func TestAGetWithUnifiedDelayDoesNotReadADeclaredLongBody(t *testing.T) {
	unifiedDelayOn(t)
	urlTestMethodIs(t, http.MethodGet)
	const slow = 500 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000000")
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	if _, err := proxy.URLTest(ctx, srv.URL, nil); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took >= slow {
		t.Fatalf("замер шёл %v: он читал тело, которое не нужно", took)
	}
}
