package outboundgroup

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// probingProvider is a provider whose check writes what each node would
// answer, as the scheduled check does, and whose nodes can be replaced.
type probingProvider struct {
	P.ProxyProvider
	mu      sync.Mutex
	proxies []C.Proxy
	version uint32
	checks  atomic.Int32
}

func (p *probingProvider) Proxies() []C.Proxy {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.proxies
}

func (p *probingProvider) Version() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.version
}

func (p *probingProvider) Touch() {}

func (p *probingProvider) HealthCheck() {
	p.checks.Add(1)
	for _, proxy := range p.Proxies() {
		if n, ok := proxy.(interface{ asked() *askedProxy }); ok {
			n.asked().writeProbe()
		}
	}
}

func (p *probingProvider) replace(proxies ...C.Proxy) {
	p.mu.Lock()
	p.proxies = proxies
	p.version++
	p.mu.Unlock()
}

func (p *askedProxy) asked() *askedProxy { return p }

// writeProbe writes a probe of the node by someone else.
func (p *askedProxy) writeProbe() {
	if p.answers.Load() {
		p.RecordProbe("", &C.ProbeResult{Held: true, Time: time.Now(), Delay: 10, Satisfied: true})
	} else {
		p.RecordProbe("", &C.ProbeResult{Held: true, Time: time.Now(), Err: C.ErrNotSupport})
	}
}

func probingGroup(nodes ...*askedProxy) (*GroupBase, *probingProvider, doubt) {
	proxies := make([]C.Proxy, len(nodes))
	for i, n := range nodes {
		proxies[i] = n
	}
	provider := &probingProvider{proxies: proxies, version: 1}
	gb := NewGroupBase(GroupBaseOption{Name: "auto", TestTimeout: 300, Providers: []P.ProxyProvider{provider}})
	return gb, provider, doubt{url: "http://probe.invalid/", all: gb.healthCheck, next: func(but C.Proxy) []C.Proxy {
		return aliveBut(gb.GetProxies(false), but, "")
	}}
}

func waitFor(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Connections that were being opened through the node when it was found dead
// fail after it. With another node alive they ask nothing: no check of the
// whole group probes the node, and the series probes it at its turns and
// gives it back to the group once it answers.
func TestLateFailuresOfTheNodeLeftLeaveTheSeriesAlone(t *testing.T) {
	a, b := deadNode("A"), askedNode("B", "192.0.2.2", true)
	gb, provider, d := probingGroup(a, b)
	var again atomic.Int32
	d.again = func() { again.Add(1) }
	pauses := []time.Duration{150 * time.Millisecond, 150 * time.Millisecond, 150 * time.Millisecond}
	gb.recheck(a, d, pauses, recheckControlPauses)
	for i := 0; i < 5; i++ {
		gb.failedOf(a, time.Now(), d)
		time.Sleep(10 * time.Millisecond)
	}
	if got := provider.checks.Load(); got != 0 {
		t.Fatalf("late failures of the node left had the whole group checked %d times", got)
	}
	waitFor(t, 2*time.Second, "the series did not probe the node at its first turn", func() bool { return a.asks.Load() >= 1 })
	a.answers.Store(true)
	waitFor(t, 2*time.Second, "the series did not give the node back", func() bool { return !a.dead.Load() && again.Load() == 1 })
	if provider.checks.Load() != 0 {
		t.Fatal("the whole group was checked")
	}
}

// A probe of the node by someone else between two turns does not end the
// series: a fresh one stands for the turn's own probe, and the series goes
// on.
func TestAForeignProbeBetweenTurnsDoesNotEndTheSeries(t *testing.T) {
	a := deadNode("A")
	gb, _, d := probingGroup(a, askedNode("B", "192.0.2.2", true))
	gb.recheck(a, d, []time.Duration{200 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond}, recheckControlPauses)
	time.Sleep(100 * time.Millisecond)
	a.writeProbe()
	time.Sleep(200 * time.Millisecond)
	if got := a.asks.Load(); got != 0 {
		t.Fatalf("probed %d times at a turn right after a fresh probe of someone else", got)
	}
	waitFor(t, 2*time.Second, "the series ended after a probe of someone else", func() bool { return a.asks.Load() >= 1 })
	a.answers.Store(true)
	waitFor(t, 2*time.Second, "the node was not found alive", func() bool { return !a.dead.Load() })
}

// A node a provider update dropped from the group is probed no more.
func TestANodeDroppedFromTheGroupEndsTheSeries(t *testing.T) {
	a, b := deadNode("A"), askedNode("B", "192.0.2.2", true)
	gb, provider, d := probingGroup(a, b)
	gb.recheck(a, d, []time.Duration{100 * time.Millisecond, 100 * time.Millisecond, 100 * time.Millisecond}, recheckControlPauses)
	provider.replace(b)
	time.Sleep(600 * time.Millisecond)
	if got := a.asks.Load(); got != 0 {
		t.Fatalf("a node dropped from the group was probed %d times", got)
	}
}

// updated is the object a provider update puts in the place of the node, with
// what the checks know of it.
func updated(n *askedProxy) *askedProxy {
	fresh := askedNode(n.name, n.addr, n.answers.Load())
	fresh.dead.Store(n.dead.Load())
	return fresh
}

// A subscription update replaces the objects of its nodes: the series goes on
// over the one that has taken the node's place.
func TestAProviderUpdateDoesNotEndTheSeries(t *testing.T) {
	a, b := deadNode("A"), askedNode("B", "192.0.2.2", true)
	gb, provider, d := probingGroup(a, b)
	var again atomic.Int32
	d.again = func() { again.Add(1) }
	pause := 100 * time.Millisecond
	gb.recheck(a, d, []time.Duration{pause, pause, pause, pause, pause}, recheckControlPauses)
	fresh := updated(a)
	provider.replace(fresh, updated(b))
	waitFor(t, 2*time.Second, "the node is not probed after the update", func() bool { return fresh.asks.Load() >= 1 })
	if a.asks.Load() != 0 {
		t.Fatal("the replaced object was probed")
	}
	// The group leaving the node by its new object starts no second series.
	_, first := followed(gb)
	gb.leftDead(fresh, d)
	if _, series := followed(gb); series != first {
		t.Fatal("a second series of one node")
	}
	fresh.answers.Store(true)
	waitFor(t, 2*time.Second, "the node was not given back", func() bool { return again.Load() == 1 })
}

// A namesake from another provider is another server.
func TestANamesakeOfAnotherProviderIsAnotherNode(t *testing.T) {
	one, two := &measuredProxy{name: "A", provider: "one"}, &measuredProxy{name: "A", provider: "two"}
	fresh := &measuredProxy{name: "A", provider: "one"}
	if got := heirOf(one, []C.Proxy{two, fresh}); got != C.Proxy(fresh) {
		t.Fatal("the node is not found among namesakes")
	}
	if heirOf(one, []C.Proxy{two}) != nil || heirOf(nil, []C.Proxy{two}) != nil {
		t.Fatal("another node was taken for it")
	}
	if got := heirOf(one, []C.Proxy{fresh, one}); got != C.Proxy(one) {
		t.Fatal("the object itself comes first")
	}
}

// The first check after an update finds the node dead before any connection
// goes through the group: the group has left it all the same.
func TestFallbackFollowsANodeThatDiedAfterAnUpdate(t *testing.T) {
	a, b := askedNode("A", "192.0.2.1", true), askedNode("B", "192.0.2.2", true)
	provider := &probingProvider{proxies: []C.Proxy{a, b}, version: 1}
	group, err := NewFallback(GroupCommonOption{Name: "fb", URL: "http://probe.invalid/"}, FallbackOption{}, a, []P.ProxyProvider{provider})
	if err != nil {
		t.Fatal(err)
	}
	endSeries(t, group.GroupBase)
	group.findAliveProxy(false)
	fresh, freshB := updated(a), updated(b)
	provider.replace(fresh, freshB)
	fresh.dead.Store(true)
	if got := group.findAliveProxy(false); got != C.Proxy(freshB) {
		t.Fatalf("chosen %s, want B", got.Name())
	}
	if node, _ := followed(group.GroupBase); node != C.Proxy(fresh) {
		t.Fatalf("a series of %v, want one of the new A", node)
	}
}
