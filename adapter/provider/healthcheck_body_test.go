package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
)

// The rounds of a health check read the whole body of a GET probe.
func TestRoundsReadTheWholeBody(t *testing.T) {
	hc := NewHealthCheck(nil, "https://check.example.com", 0, 0, false, nil)
	defer hc.close()
	if !C.ProbeBody(hc.ctx) {
		t.Fatal("проверка по расписанию не читает тело")
	}
}

// A probe takes the verdict of a probe of the same node already running,
// unless it reads the whole body and that one stopped at the headers.
func TestWhichProbeTakesTheVerdictOfARunningOne(t *testing.T) {
	for _, tc := range []struct {
		flight      probeFlight
		body, takes bool
	}{
		{probeFlight{outcome: probePassed, body: true}, true, true},
		{probeFlight{outcome: probePassed, body: true}, false, true},
		{probeFlight{outcome: probeFailed, body: false}, false, true},
		{probeFlight{outcome: probePassed, body: false}, true, false},
		{probeFlight{outcome: probeCancelled, body: true}, false, false},
	} {
		if got := tc.flight.takes(tc.body); got != tc.takes {
			t.Fatalf("проба с телом %v, идущая %+v: берёт %v, а не %v", tc.body, tc.flight, got, tc.takes)
		}
	}
}

// A body cut on its way says nothing of the device's network: when it is cut
// through every node, the round takes it for a lost network.
func TestACutBodyIsNotAnAnswerOfTheFarSide(t *testing.T) {
	if farSideAnswered(&C.ProbeResult{Held: true, Stage: C.ProbeStageBody, Status: http.StatusOK}) {
		t.Fatal("обрезанное тело считается ответом сети")
	}
}

// A probe of a live node between rounds stops at the headers.
func TestProbeNodeOfALiveNodeStopsAtTheHeaders(t *testing.T) {
	saved := adapter.URLTestConfigNow()
	adapter.SetURLTestConfig(http.MethodGet, "", "")
	t.Cleanup(func() { adapter.SetURLTestConfig(saved.Method, saved.URL, saved.Status) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "65536")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 16<<10))
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer srv.Close()

	p := adapter.NewProxy(outbound.NewDirect())
	if _, err := ProbeNode(context.Background(), p, srv.URL, nil, time.Second); err != nil {
		t.Fatalf("живой узел между проверками: %v", err)
	}
}

// A round that finds a probe of the node stopping at the headers waits for it
// and probes the node itself: it does not take that verdict.
func TestARoundProbesItselfAfterAProbeThatStoppedAtTheHeaders(t *testing.T) {
	saved := adapter.URLTestConfigNow()
	adapter.SetURLTestConfig(http.MethodGet, "", "")
	t.Cleanup(func() { adapter.SetURLTestConfig(saved.Method, saved.URL, saved.Status) })
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			time.Sleep(300 * time.Millisecond)
		}
		w.Header().Set("Content-Length", "65536")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 16<<10))
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	p := adapter.NewProxy(outbound.NewDirect())
	between := make(chan error, 1)
	go func() {
		_, err := ProbeNode(context.Background(), p, srv.URL, nil, time.Second)
		between <- err
	}()
	for requests.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	hc := NewHealthCheck(nil, srv.URL, 1000, 0, false, nil)
	defer hc.close()
	// The round books its turn to the host only when it probes itself, not
	// while it waits for the other probe.
	var booked atomic.Bool
	round := &HealthCheck{ctx: C.WithProbeBooked(hc.ctx, func() { booked.Store(true) }), timeout: hc.timeout}
	early := time.AfterFunc(150*time.Millisecond, func() {
		if booked.Load() {
			t.Error("проверка отметила очередь, пока ждала чужую пробу до заголовков")
		}
	})
	defer early.Stop()
	outcome, _ := round.probe(p, srv.URL, nil)
	if err := <-between; err != nil {
		t.Fatalf("проба до заголовков: %v", err)
	}
	if outcome == probePassed || outcome == probeShared || p.AliveForTestUrl(srv.URL) {
		t.Fatalf("проверка взяла итог пробы до заголовков: %v, живой %v", outcome, p.AliveForTestUrl(srv.URL))
	}
}

// A HEAD probe reads no body: a round takes the verdict of a probe of the
// node already running, as it does without url-test-method.
func TestARoundTakesTheVerdictOfARunningProbeOfAHead(t *testing.T) {
	saved := adapter.URLTestConfigNow()
	adapter.SetURLTestConfig(http.MethodHead, "", "")
	t.Cleanup(func() { adapter.SetURLTestConfig(saved.Method, saved.URL, saved.Status) })
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			time.Sleep(300 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := adapter.NewProxy(outbound.NewDirect())
	between := make(chan error, 1)
	go func() {
		_, err := ProbeNode(context.Background(), p, srv.URL, nil, time.Second)
		between <- err
	}()
	for requests.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	hc := NewHealthCheck(nil, srv.URL, 1000, 0, false, nil)
	defer hc.close()
	outcome, result := hc.probe(p, srv.URL, nil)
	if err := <-between; err != nil {
		t.Fatalf("проба между проверками: %v", err)
	}
	if outcome != probeShared || result == nil || !result.OK() || requests.Load() != 1 {
		t.Fatalf("проверка не взяла итог идущей пробы HEAD: %v, запросов %d", outcome, requests.Load())
	}
}
