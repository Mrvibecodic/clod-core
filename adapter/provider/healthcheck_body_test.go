package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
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
