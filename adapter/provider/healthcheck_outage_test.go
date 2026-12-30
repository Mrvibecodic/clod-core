package provider

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	C "github.com/metacubex/mihomo/constant"
)

func allAlive(t *testing.T, proxies []C.Proxy, url, when string) {
	t.Helper()
	for i, p := range proxies {
		if !p.AliveForTestUrl(url) {
			t.Fatalf("%s: node %d is marked dead: %v", when, i, delays(p.(*adapter.Proxy).DelayHistoryForTestUrl(url)))
		}
	}
}

// Two groups share nodes: the round that takes the outcome of the other's
// probes has asked those nodes as well, and an outage marks none of its own.
func TestAnOutageMarksNoNodeOfARoundThatSharedTheOthers(t *testing.T) {
	net := &deviceNet{}
	net.down.Store(true)
	_, proxies, url := roundOf(t, net, 3)
	flights := make([]*probeFlight, 2)
	for i := range flights {
		i := i
		flights[i] = &probeFlight{done: make(chan struct{}), body: true, outcome: probeStalled}
		key := probeFlightKey(proxies[i], url, nil)
		probeFlights.Lock()
		probeFlights.m[key] = flights[i]
		probeFlights.Unlock()
		time.AfterFunc(300*time.Millisecond, func() {
			probeFlights.Lock()
			delete(probeFlights.m, key)
			probeFlights.Unlock()
			close(flights[i].done)
		})
	}
	runRoundOf(t, proxies, url)
	allAlive(t, proxies, url, "an outage")
}

// Rounds of an unused provider are skipped: what a round found before the
// break says nothing about the silence after it.
func TestTheSilenceBeforeASkippedRoundIsForgotten(t *testing.T) {
	silenceLimit(t, 4*time.Second)
	net := &deviceNet{}
	net.down.Store(true)
	_, proxies, url := roundOf(t, net, 3)
	hc := NewHealthCheck(proxies, url, roundTestTimeout, 2, false, nil)
	t.Cleanup(hc.close)
	hc.check()
	allAlive(t, proxies, url, "the first outage")
	time.Sleep(5 * time.Second)
	hc.check()
	allAlive(t, proxies, url, "a new outage")
}

// A list replaced while a silent round waits for its retry is probed at once.
func TestANewListEndsTheWaitOfASilentRound(t *testing.T) {
	net := &deviceNet{}
	net.down.Store(true)
	_, proxies, url := roundOf(t, net, 2)
	roundRetryDelay = 20 * time.Second
	hc := NewHealthCheck(proxies, url, roundTestTimeout, 0, false, nil)
	t.Cleanup(hc.close)
	fresh, freshProxies, _ := roundOf(t, &deviceNet{}, 2)
	roundRetryDelay = 20 * time.Second
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		hc.check()
	}()
	time.Sleep(3 * time.Second)
	hc.setProxies(freshProxies)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the new list waits for the retry of the old one")
	}
	for i, node := range fresh {
		if node.dials.Load() == 0 {
			t.Fatalf("new node %d was not probed", i)
		}
	}
	allAlive(t, proxies, url, "the old list")
}

// A caller that gives a probe up has found nothing out about the node.
func TestACancelledProbeMarksNothing(t *testing.T) {
	net := &deviceNet{}
	net.down.Store(true)
	_, proxies, url := roundOf(t, net, 1)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	if _, err := proxies[0].URLTest(ctx, url, nil); err == nil {
		t.Fatal("the probe was given up")
	}
	allAlive(t, proxies, url, "a probe given up")
	ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, _ = proxies[0].URLTest(ctx, url, nil)
	if proxies[0].AliveForTestUrl(url) {
		t.Fatal("a probe that ran out of time marks the node")
	}
}
