package adapter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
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

func urlTestIs(t *testing.T, method, address, status string) {
	saved := URLTestConfigNow()
	SetURLTestConfig(method, address, status)
	t.Cleanup(func() { SetURLTestConfig(saved.Method, saved.URL, saved.Status) })
}

func urlTestMethodIs(t *testing.T, method string) {
	urlTestIs(t, method, "", "")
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

func countingServer(t *testing.T, answer http.HandlerFunc) (url string, methods *[]string) {
	var mu sync.Mutex
	methods = new([]string)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		*methods = append(*methods, r.Method)
		mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, methods
}

func answerWith(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

// With GET, url-test-url takes every delay test to its own address, and the
// outcome stays under the address of the test, where groups look for it.
func TestAGetGoesToUrlTestUrl(t *testing.T) {
	group, groupGot := countingServer(t, answerWith(http.StatusNoContent))
	own, ownGot := countingServer(t, answerWith(http.StatusNoContent))
	urlTestIs(t, "GET", own+"/ping", "")

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := proxy.URLTest(ctx, group, nil); err != nil {
		t.Fatal(err)
	}
	if len(*groupGot) != 0 || len(*ownGot) != 1 || (*ownGot)[0] != http.MethodGet {
		t.Fatalf("адрес группы получил %v, свой адрес %v", *groupGot, *ownGot)
	}
	if !proxy.AliveForTestUrl(group) || proxy.LastDelayForTestUrl(group) == 0xffff {
		t.Fatal("итог проверки не записан под адресом группы")
	}
}

// With GET, url-test-status replaces the expected status of every test; without
// it the test keeps its own.
func TestUrlTestStatusReplacesTheExpectedStatusOfTheTest(t *testing.T) {
	expect204, err := utils.NewUnsignedRanges[uint16]("204")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status string
		alive  bool
	}{
		{"", false},
		{"200", true},
		{"200-299/302", true},
		{"404", false},
	} {
		own, _ := countingServer(t, answerWith(http.StatusOK))
		urlTestIs(t, "GET", own, tc.status)
		proxy := NewProxy(outbound.NewDirect())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, _ = proxy.URLTest(ctx, "https://group.example.com/generate_204", expect204)
		cancel()
		if got := proxy.AliveForTestUrl("https://group.example.com/generate_204"); got != tc.alive {
			t.Fatalf("url-test-status %q, ответ 200: живой %v, а не %v", tc.status, got, tc.alive)
		}
	}
}

// Without GET, url-test-url and url-test-status change nothing: a HEAD goes to
// the address of the test and expects its status.
func TestUrlTestUrlAndStatusNeedGet(t *testing.T) {
	group, groupGot := countingServer(t, answerWith(http.StatusNoContent))
	own, ownGot := countingServer(t, answerWith(http.StatusOK))
	urlTestIs(t, "HEAD", own, "200")
	expect204, _ := utils.NewUnsignedRanges[uint16]("204")

	proxy := NewProxy(outbound.NewDirect())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := proxy.URLTest(ctx, group, expect204); err != nil {
		t.Fatal(err)
	}
	if len(*ownGot) != 0 || len(*groupGot) != 1 || (*groupGot)[0] != http.MethodHead || !proxy.AliveForTestUrl(group) {
		t.Fatalf("адрес группы получил %v, свой адрес %v, живой %v", *groupGot, *ownGot, proxy.AliveForTestUrl(group))
	}
}

func TestParseURLTestConfig(t *testing.T) {
	for _, tc := range []struct {
		method, address, status string
		want                    URLTestConfig
		problems                int
	}{
		{"", "", "", URLTestConfig{Method: "HEAD"}, 0},
		{"get", " https://check.example.com/ping ", " 200/204 ", URLTestConfig{"GET", "https://check.example.com/ping", "200/204"}, 0},
		{"GET", "HTTP://check.example.com", "", URLTestConfig{"GET", "HTTP://check.example.com", ""}, 0},
		{"POST", "https://check.example.com", "200", URLTestConfig{Method: "HEAD"}, 3},
		{"HEAD", "https://check.example.com", "", URLTestConfig{Method: "HEAD"}, 1},
		{"GET", "ftp://check.example.com", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "check.example.com/ping", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://:443", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://check.example.com:99999", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://check.example.com:0", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://[::1]:8443/ping", "", URLTestConfig{"GET", "https://[::1]:8443/ping", ""}, 0},
		{"GET", "https://::1/ping", "", URLTestConfig{Method: "GET"}, 1},
		{"GET", "https://check.example.com:/ping", "", URLTestConfig{"GET", "https://check.example.com:/ping", ""}, 0},
		{"GET", "https://user@check.example.com", "", URLTestConfig{"GET", "https://user@check.example.com", ""}, 0},
		{"GET", "", "two hundred", URLTestConfig{Method: "GET"}, 1},
	} {
		got, problems := ParseURLTestConfig(tc.method, tc.address, tc.status)
		if got != tc.want || len(problems) != tc.problems {
			t.Fatalf("%q %q %q: %+v %q, а не %+v и %d замечаний", tc.method, tc.address, tc.status, got, problems, tc.want, tc.problems)
		}
	}
}

// cutBodyServer answers with the headers and cut bytes of the body, then
// sends nothing more, as a path that cuts traffic after the first kilobytes.
func cutBodyServer(t *testing.T, cut int) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(cut+64<<10))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, cut))
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func probeOnce(t *testing.T, proxy C.Proxy, ctx context.Context, url string) *C.ProbeResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ctx, held := C.WithHeldProbe(ctx)
	_, _ = proxy.URLTest(ctx, url, nil)
	return held
}

// A GET probe of a round reads the body to its end: a body cut on its way
// fails the probe, a whole one passes it.
func TestAGetOfARoundReadsTheWholeBody(t *testing.T) {
	urlTestMethodIs(t, http.MethodGet)
	round := C.WithProbeBody(context.Background())
	proxy := NewProxy(outbound.NewDirect())

	if held := probeOnce(t, proxy, round, cutBodyServer(t, 16<<10)); held.OK() || held.Stage != C.ProbeStageBody {
		t.Fatalf("обрезанное тело: %s", held)
	}
	whole := httptest.NewServer(bodyOf(64 << 10))
	t.Cleanup(whole.Close)
	if held := probeOnce(t, proxy, round, whole.URL); !held.OK() {
		t.Fatalf("целое тело: %s", held)
	}
}

// Between rounds a GET probe of a live node stops at the headers.
func TestAGetBetweenRoundsOfALiveNodeStopsAtTheHeaders(t *testing.T) {
	urlTestMethodIs(t, http.MethodGet)
	proxy := NewProxy(outbound.NewDirect())
	if held := probeOnce(t, proxy, context.Background(), cutBodyServer(t, 16<<10)); !held.OK() {
		t.Fatalf("живой узел вне проверки: %s", held)
	}
}

// A body longer than probeBodyMax counts as come whole once that much came.
func TestAGetOfARoundStopsAtProbeBodyMax(t *testing.T) {
	urlTestMethodIs(t, http.MethodGet)
	proxy := NewProxy(outbound.NewDirect())
	round := C.WithProbeBody(context.Background())
	if held := probeOnce(t, proxy, round, cutBodyServer(t, probeBodyMax+1)); !held.OK() {
		t.Fatalf("тело длиннее предела: %s", held)
	}
}

// A HEAD probe of a round is as before: no body to read.
func TestAHeadOfARoundIsAsBefore(t *testing.T) {
	unifiedDelayOn(t)
	var later atomic.Int32
	url := unifiedDelayServer(t,
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1000000")
			w.WriteHeader(http.StatusOK)
		},
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			noContent(w, r)
		})
	proxy := NewProxy(outbound.NewDirect())
	if held := probeOnce(t, proxy, C.WithProbeBody(context.Background()), url); !held.OK() || later.Load() != 1 {
		t.Fatalf("HEAD в проверке: %s, второй запрос %d раз", held, later.Load())
	}
}

// With unified-delay a probe of a round reads the whole first body, longer
// than probeBodyLimit too, and asks again on the same connection.
func TestAGetOfARoundWithUnifiedDelayAsksAgainAfterAWholeLongBody(t *testing.T) {
	unifiedDelayOn(t)
	urlTestMethodIs(t, http.MethodGet)
	var later atomic.Int32
	url := unifiedDelayServer(t, declaredBodyOf(2*probeBodyLimit),
		func(w http.ResponseWriter, r *http.Request) {
			later.Add(1)
			noContent(w, r)
		})
	proxy := NewProxy(outbound.NewDirect())
	if held := probeOnce(t, proxy, C.WithProbeBody(context.Background()), url); !held.OK() || later.Load() != 1 {
		t.Fatalf("%s, второй запрос %d раз", held, later.Load())
	}
}
