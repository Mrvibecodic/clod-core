package provider

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
)

// twoWays is a node whose streams go over a connection with one delay and
// whose new connections have another; a negative one never answers.
type twoWays struct {
	*outbound.Direct
	kept, spare time.Duration
	idle        bool

	mu            sync.Mutex
	taken, closed int
	dials         map[any]int
}

func (n *twoWays) SpareConn() C.SpareConn {
	if n.idle {
		return nil
	}
	return n
}

func (n *twoWays) Kept(ctx context.Context) context.Context  { return C.PinConn(ctx, "kept") }
func (n *twoWays) Spare(ctx context.Context) context.Context { return C.PinConn(ctx, "spare") }

func (n *twoWays) Take() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.taken++
	return true
}

func (n *twoWays) Drop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.closed++
}

func (n *twoWays) count() (taken, closed int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.taken, n.closed
}

func (n *twoWays) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	pin := C.PinnedConn(ctx)
	n.mu.Lock()
	n.dials[pin]++
	n.mu.Unlock()
	delay := n.kept
	if pin == "spare" {
		delay = n.spare
	}
	if delay < 0 {
		return nil, errors.New("no answer")
	}
	conn, err := n.Direct.DialContext(ctx, metadata)
	if err != nil {
		return nil, err
	}
	return outbound.NewConn(&lateConn{Conn: conn, delay: delay}, n), nil
}

type lateConn struct {
	net.Conn
	delay time.Duration
}

func (c *lateConn) Write(b []byte) (int, error) {
	time.Sleep(c.delay)
	return c.Conn.Write(b)
}

func compareTwoWays(t *testing.T, kept, spare time.Duration) (*twoWays, *adapter.Proxy, string) {
	t.Helper()
	target := newProbeTarget(t, 0)
	node := &twoWays{Direct: outbound.NewDirect(), kept: kept, spare: spare, dials: map[any]int{}}
	p := adapter.NewProxy(node)
	// Its turn has come long ago.
	p.PathCheck().Due(target.url(), 1, time.Now().Add(-time.Hour))
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	return node, p, target.url()
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
	}
}

func TestComparisonMovesToAQuickerConnection(t *testing.T) {
	node, p, url := compareTwoWays(t, 150*time.Millisecond, 10*time.Millisecond)
	waitUntil(t, "the quicker connection was not taken", func() bool { taken, _ := node.count(); return taken == 1 })
	waitUntil(t, "the node still shows the delay of the old connection", func() bool {
		history := p.DelayHistoryForTestUrl(url)
		return len(history) == 1 && history[0].Delay > 0 && history[0].Delay < 100
	})
	if _, closed := node.count(); closed != 0 {
		t.Fatal("the connection taken was dropped as well")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.dials["kept"] != pathSamples || node.dials["spare"] != pathSamples+1 || node.dials[nil] != 0 {
		t.Fatalf("probes: %v", node.dials)
	}
}

func TestComparisonStaysOnAConnectionAsGood(t *testing.T) {
	defer func(linger time.Duration) { pathLinger = linger }(pathLinger)
	pathLinger = time.Second
	node, p, url := compareTwoWays(t, 60*time.Millisecond, 50*time.Millisecond)
	waitUntil(t, "the comparison did not end", func() bool {
		node.mu.Lock()
		defer node.mu.Unlock()
		return node.dials["spare"] == pathSamples+1
	})
	time.Sleep(200 * time.Millisecond)
	if taken, closed := node.count(); taken != 0 || closed != 0 {
		t.Fatalf("taken %d, closed at once %d", taken, closed)
	}
	waitUntil(t, "the connection that was no better stays open", func() bool { _, closed := node.count(); return closed == 1 })
	if len(p.DelayHistoryForTestUrl(url)) != 0 {
		t.Fatal("a comparison that changed nothing wrote to the node")
	}
}

func TestComparisonDropsAConnectionThatDoesNotOpen(t *testing.T) {
	node, _, _ := compareTwoWays(t, 60*time.Millisecond, -1)
	waitUntil(t, "a connection that did not open was kept", func() bool { _, closed := node.count(); return closed == 1 })
	taken, _ := node.count()
	node.mu.Lock()
	defer node.mu.Unlock()
	if taken != 0 || node.dials["kept"] != 0 {
		t.Fatal("compared with a connection that did not open")
	}
}

func TestComparisonLeavesAConnectionThatWentSilent(t *testing.T) {
	node, _, _ := compareTwoWays(t, -1, 10*time.Millisecond)
	waitUntil(t, "the node stays on a silent connection", func() bool { taken, _ := node.count(); return taken == 1 })
}

func dueTwoWays(t *testing.T, plan ...string) (*twoWays, *adapter.Proxy, *probeTarget) {
	t.Helper()
	target := newProbeTarget(t, 300*time.Millisecond, plan...)
	node := &twoWays{Direct: outbound.NewDirect(), kept: 150 * time.Millisecond, spare: 10 * time.Millisecond, dials: map[any]int{}}
	p := adapter.NewProxy(node)
	p.PathCheck().Due(target.url(), 1, time.Now().Add(-time.Hour))
	return node, p, target
}

func TestAProbeAClientAsksForStartsAComparison(t *testing.T) {
	node, p, target := dueTwoWays(t)
	if _, err := ProbeNode(context.Background(), p, target.url(), nil, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "no comparison after the probe", func() bool { taken, _ := node.count(); return taken == 1 })
}

func TestTheScheduledCheckStartsAComparison(t *testing.T) {
	node, p, target := dueTwoWays(t)
	hc := NewHealthCheck([]C.Proxy{p}, target.url(), 2000, 300, false, nil)
	defer hc.close()
	hc.check()
	waitUntil(t, "no comparison after the check", func() bool { taken, _ := node.count(); return taken == 1 })
}

func TestNoComparisonWhileAnotherProbeRuns(t *testing.T) {
	node, p, target := dueTwoWays(t, "slow")
	probed := make(chan struct{})
	go func() {
		defer close(probed)
		_, _ = p.URLTest(context.Background(), target.url(), nil)
	}()
	waitUntil(t, "the probe did not start", p.Probing)
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	<-probed
	node.mu.Lock()
	compared := node.dials["spare"] != 0
	node.mu.Unlock()
	if compared {
		t.Fatal("the stream of a probe was taken for one of the user")
	}
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	waitUntil(t, "the skipped comparison used the turn up", func() bool { taken, _ := node.count(); return taken == 1 })
}

func TestANodeWithoutStreamsKeepsItsTurn(t *testing.T) {
	node, p, target := dueTwoWays(t)
	node.idle = true
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	node.idle = false
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	waitUntil(t, "the turn was used up with nothing to compare", func() bool { taken, _ := node.count(); return taken == 1 })
}

func TestComparisonDoesNotReviveADeadNode(t *testing.T) {
	node, p, target := dueTwoWays(t)
	p.RecordProbe(target.url(), &C.ProbeResult{Held: true, Err: errors.New("no answer"), Time: time.Now()})
	comparePaths(p, target.url(), nil, 2*time.Second, 1)
	waitUntil(t, "no comparison", func() bool { taken, _ := node.count(); return taken == 1 })
	time.Sleep(200 * time.Millisecond)
	if p.AliveForTestUrl(target.url()) {
		t.Fatal("a comparison brought a dead node back")
	}
}
