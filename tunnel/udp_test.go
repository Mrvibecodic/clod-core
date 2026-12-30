package tunnel

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/require"
)

// udpExit is a node that sends from an address of its own, so a site sees which
// route a packet took.
type udpExit struct {
	C.Proxy
	name, addr string
	delay      time.Duration
	reject     bool
	fail       atomic.Bool
	opened     atomic.Int32
	flows      sync.Map
}

func (e *udpExit) Name() string                     { return e.name }
func (e *udpExit) Type() C.AdapterType              { return C.Direct }
func (e *udpExit) SupportUDP() bool                 { return true }
func (e *udpExit) Unwrap(*C.Metadata, bool) C.Proxy { return nil }

func (e *udpExit) ListenPacketContext(_ context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	time.Sleep(e.delay)
	if e.fail.Load() {
		return nil, errors.New("no way")
	}
	e.opened.Add(1)
	e.flows.Store(metadata.SourceFlow(), true)
	pc, err := net.ListenPacket("udp", e.addr+":0")
	if err != nil {
		return nil, err
	}
	if e.reject {
		_ = pc.Close()
	}
	return &exitConn{EnhancePacketConn: N.NewEnhancePacketConn(pc), name: e.name}, nil
}

type exitConn struct {
	N.EnhancePacketConn
	name string
}

func (c *exitConn) Chains() C.Chain                               { return C.Chain{c.name} }
func (c *exitConn) ProviderChains() C.Chain                       { return nil }
func (c *exitConn) AppendToChains(C.ProxyAdapter)                 {}
func (c *exitConn) RemoteDestination() string                     { return "" }
func (c *exitConn) ResolveUDP(context.Context, *C.Metadata) error { return nil }

type portRule struct {
	C.Rule
	ports map[uint16]string
	calls atomic.Int32
}

func (r *portRule) Match(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	r.calls.Add(1)
	if name, ok := r.ports[metadata.DstPort]; ok {
		return true, name
	}
	return true, "A"
}
func (r *portRule) RuleType() C.RuleType    { return C.MATCH }
func (r *portRule) Adapter() string         { return "" }
func (r *portRule) Payload() string         { return "" }
func (r *portRule) ProviderNames() []string { return nil }

// udpSite answers each packet with the address it came from and what it said.
func udpSite(t *testing.T) *net.UDPAddr {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			host := from.(*net.UDPAddr).IP.String()
			_, _ = pc.WriteTo([]byte(host+" "+string(buf[:n])), from)
		}
	}()
	return pc.LocalAddr().(*net.UDPAddr)
}

// udpApp is a local socket of an application.
type udpApp struct {
	addr    *net.UDPAddr
	got     chan string
	sent    atomic.Int32
	dropped atomic.Int32
}

type appPacket struct {
	app  *udpApp
	data []byte
	once sync.Once
}

func (p *appPacket) Data() []byte        { return p.data }
func (p *appPacket) LocalAddr() net.Addr { return p.app.addr }
func (p *appPacket) Drop()               { p.once.Do(func() { p.app.dropped.Add(1) }) }
func (p *appPacket) WriteBack(b []byte, addr net.Addr) (int, error) {
	p.app.got <- fmt.Sprintf("%d: %s", addr.(*net.UDPAddr).Port, b)
	return len(b), nil
}

var nextAppPort atomic.Int32

func newUDPApp() *udpApp {
	return &udpApp{addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 20000 + int(nextAppPort.Add(1))}, got: make(chan string, 4096)}
}

func (a *udpApp) send(to *net.UDPAddr, data string) {
	a.sent.Add(1)
	source, target := a.addr.AddrPort(), to.AddrPort()
	handleUDPConn(C.NewPacketAdapter(&appPacket{app: a, data: []byte(data)}, &C.Metadata{
		NetWork: C.UDP, Type: C.SOCKS5,
		SrcIP: source.Addr().Unmap(), SrcPort: source.Port(),
		DstIP: target.Addr().Unmap(), DstPort: target.Port(),
	}))
}

func (a *udpApp) receive(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-a.got:
		require.Equal(t, want, got)
	case <-time.After(5 * time.Second):
		t.Fatalf("no answer, want %q", want)
	}
}

func (a *udpApp) source() *udpSource {
	unexpected := false
	source := natTable.GetOrCreate(a.addr.String(), func() C.PacketSource { unexpected = true; return newUDPSource("") })
	if unexpected {
		natTable.Delete(a.addr.String())
		return nil
	}
	return source.(*udpSource)
}

// flow returns a flow that is dialed.
func (s *udpSource) flow(name string) *udpFlow {
	s.mu.Lock()
	flow := s.flows[name]
	s.mu.Unlock()
	if flow != nil {
		<-flow.ready
	}
	return flow
}

func (a *udpApp) closeFlow(name string) {
	statistic.DefaultManager.Range(func(c statistic.Tracker) bool {
		info := c.Info()
		if info.Metadata.SrcPort == uint16(a.addr.Port) && info.Metadata.UDPRoute == name {
			_ = c.Close()
		}
		return true
	})
}

func udpRoutes(t *testing.T, ports map[uint16]string) (a, b *udpExit, rule *portRule) {
	a, b = &udpExit{name: "A", addr: "127.0.0.2"}, &udpExit{name: "B", addr: "127.0.0.3"}
	nodes := map[string]C.Proxy{"A": a, "B": b, "REJECT": &udpExit{name: "REJECT", addr: "127.0.0.4", reject: true}}
	rule = &portRule{ports: ports}
	oldProxies, oldProviders := UpdateProxies(nodes, nil)
	oldRules, oldSubRules, oldRuleProviders := UpdateRules([]C.Rule{rule}, nil, nil)
	oldMode, oldStatus := Mode(), status.Load()
	SetMode(Rule)
	OnRunning()
	t.Cleanup(func() {
		UpdateProxies(oldProxies, oldProviders)
		UpdateRules(oldRules, oldSubRules, oldRuleProviders)
		SetMode(oldMode)
		status.Store(oldStatus)
	})
	return
}

func answer(site *net.UDPAddr, exit, data string) string {
	return fmt.Sprintf("%d: %s %s", site.Port, exit, data)
}

func TestUDPEachDestinationByItsRule(t *testing.T) {
	first, second, third := udpSite(t), udpSite(t), udpSite(t)
	a, b, rule := udpRoutes(t, map[uint16]string{uint16(second.Port): "B"})
	for _, order := range [][]*net.UDPAddr{{first, second, third}, {second, first, third}} {
		app := newUDPApp()
		before := a.opened.Load() + b.opened.Load()
		calls := rule.calls.Load()
		for round := 0; round < 3; round++ {
			for _, site := range order {
				exit := a.addr
				if site == second {
					exit = b.addr
				}
				app.send(site, "x")
				app.receive(t, answer(site, exit, "x"))
			}
		}
		require.EqualValues(t, 2, a.opened.Load()+b.opened.Load()-before, "one flow for each route")
		for _, exit := range []*udpExit{a, b} {
			_, ok := exit.flows.Load(app.addr.String() + " " + exit.name)
			require.True(t, ok, "a flow is known by its socket and route")
		}
		require.EqualValues(t, 3, rule.calls.Load()-calls, "the rules are matched once for a destination")
	}
}

func TestUDPKeepsTheOrderWhileDialing(t *testing.T) {
	site := udpSite(t)
	a, _, _ := udpRoutes(t, nil)
	a.delay = 100 * time.Millisecond
	app := newUDPApp()
	for i := 0; i < 200; i++ {
		app.send(site, fmt.Sprint(i))
		if i >= 60 {
			time.Sleep(3 * time.Millisecond)
		}
	}
	for i := 0; i < 200; i++ {
		app.receive(t, answer(site, a.addr, fmt.Sprint(i)))
	}
}

func TestUDPFlowsEndOnTheirOwn(t *testing.T) {
	first, second := udpSite(t), udpSite(t)
	a, b, _ := udpRoutes(t, map[uint16]string{uint16(second.Port): "B"})
	app := newUDPApp()
	app.send(first, "1")
	app.receive(t, answer(first, a.addr, "1"))
	app.send(second, "2")
	app.receive(t, answer(second, b.addr, "2"))

	sockets := map[*net.UDPAddr]*net.UDPConn{}
	for _, site := range []*net.UDPAddr{first, second} {
		local, err := net.DialUDP("udp", nil, site)
		require.NoError(t, err)
		require.True(t, natTable.AddForLocalConn(app.addr.String(), site.String(), local))
		sockets[site] = local
	}

	app.closeFlow("A")
	require.Eventually(t, func() bool {
		s := app.source()
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.flows) == 1 && len(s.dests) == 1
	}, 5*time.Second, 5*time.Millisecond)
	_, err := sockets[first].Write([]byte("x"))
	require.ErrorIs(t, err, net.ErrClosed, "the socket goes with the destination")
	require.Nil(t, natTable.GetForLocalConn(app.addr.String(), first.String()))
	_, err = sockets[second].Write([]byte("x"))
	require.NoError(t, err)
	app.send(second, "3")
	app.receive(t, answer(second, b.addr, "3"))
	require.EqualValues(t, 1, b.opened.Load())
	app.send(first, "4")
	app.receive(t, answer(first, a.addr, "4"))
	require.EqualValues(t, 2, a.opened.Load())

	app.closeFlow("A")
	app.closeFlow("B")
	require.Eventually(t, func() bool { return app.source() == nil }, 5*time.Second, 5*time.Millisecond)
	_, err = sockets[second].Write([]byte("x"))
	require.ErrorIs(t, err, net.ErrClosed)
	app.send(first, "5")
	app.receive(t, answer(first, a.addr, "5"))
}

// A peer that writes to the address known from one flow gets the answers from
// there, whatever the rules say of it and whoever wrote first.
func TestUDPAnswersAPeerTheWayItWrites(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(app *udpApp, b *udpExit, peer *net.UDPAddr)
		after  func(app *udpApp)
	}{
		"the peer is first": {},
		"the app is first": {before: func(app *udpApp, b *udpExit, peer *net.UDPAddr) {
			app.send(peer, "check")
			for app.source().flow("B") == nil {
				time.Sleep(time.Millisecond)
			}
		}},
		"while the route is found": {before: func(app *udpApp, b *udpExit, peer *net.UDPAddr) {
			b.delay = 200 * time.Millisecond
			app.send(peer, "check")
		}, after: func(app *udpApp) {
			for s := app.source(); ; time.Sleep(time.Millisecond) {
				s.mu.Lock()
				waiting := s.waiting
				s.mu.Unlock()
				if waiting == 0 {
					return
				}
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			site := udpSite(t)
			peer, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer peer.Close()
			peerAddr := peer.LocalAddr().(*net.UDPAddr)
			a, b, _ := udpRoutes(t, map[uint16]string{uint16(peerAddr.Port): "B"})
			app := newUDPApp()
			app.send(site, "x")
			app.receive(t, answer(site, a.addr, "x"))
			if tc.before != nil {
				tc.before(app, b, peerAddr)
			}
			outside := app.source().flow("A").pc.LocalAddr()
			_, err = peer.WriteTo([]byte("hello"), outside)
			require.NoError(t, err)
			app.receive(t, fmt.Sprintf("%d: hello", peerAddr.Port))
			if tc.after != nil {
				tc.after(app)
				_, err = peer.WriteTo([]byte("hello"), outside)
				require.NoError(t, err)
				app.receive(t, fmt.Sprintf("%d: hello", peerAddr.Port))
			}
			app.send(peerAddr, "answer")
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
			for buf := make([]byte, 100); ; {
				n, from, err := peer.ReadFrom(buf)
				require.NoError(t, err)
				if string(buf[:n]) == "answer" {
					require.Equal(t, outside.String(), from.String())
					break
				}
			}
		})
	}
}

// Two routes to one site: an answer over each keeps the site on its own.
func TestUDPAnsweredDestinationKeepsItsRoute(t *testing.T) {
	first, second := udpSite(t), udpSite(t)
	a, b, _ := udpRoutes(t, map[uint16]string{uint16(second.Port): "B"})
	app := newUDPApp()
	app.send(first, "1")
	app.receive(t, answer(first, a.addr, "1"))
	app.send(second, "2")
	app.receive(t, answer(second, b.addr, "2"))
	received := app.source().flow("A").receivedFrom()
	received(second.AddrPort())
	app.send(second, "3")
	app.receive(t, answer(second, b.addr, "3"))
}

func TestUDPFailedRouteLeavesTheOthers(t *testing.T) {
	first, second, rejected := udpSite(t), udpSite(t), udpSite(t)
	a, b, _ := udpRoutes(t, map[uint16]string{uint16(second.Port): "B", uint16(rejected.Port): "REJECT"})
	b.fail.Store(true)
	app := newUDPApp()
	app.send(first, "1")
	app.receive(t, answer(first, a.addr, "1"))
	app.send(rejected, "no")
	app.send(second, "no")
	app.send(first, "2")
	app.receive(t, answer(first, a.addr, "2"))
	require.Eventually(t, func() bool {
		s := app.source()
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.flows) == 1 && len(s.dests) == 1 && s.waiting == 0
	}, 15*time.Second, 10*time.Millisecond)
	b.fail.Store(false)
	app.send(second, "3")
	app.receive(t, answer(second, b.addr, "3"))
}

func TestUDPForgetsIdleDestinations(t *testing.T) {
	s := newUDPSource("test")
	flow := &udpFlow{name: "A", source: s}
	s.flows["A"] = flow
	busy := udpDest{host: "busy"}
	s.dests[busy] = &udpRoute{flow: flow, lastUsed: time.Now()}
	waiting := udpDest{host: "waiting"}
	s.dests[waiting] = &udpRoute{}
	old := time.Now().Add(-2 * udpTimeout)
	for i := 0; i < udpDestsSweep; i++ {
		s.dests[udpDest{host: fmt.Sprint(i)}] = &udpRoute{flow: flow, lastUsed: old}
	}
	s.sweepLocked()
	require.Equal(t, 2, len(s.dests))
	require.Contains(t, s.dests, busy)
	require.Contains(t, s.dests, waiting)
}

// Sources come and go under load: nothing may stay behind but a packet or two
// that met the end of their flow and are left to the garbage collector.
func TestUDPLeavesNothingBehind(t *testing.T) {
	sites := []*net.UDPAddr{udpSite(t), udpSite(t), udpSite(t), udpSite(t)}
	udpRoutes(t, map[uint16]string{uint16(sites[1].Port): "B", uint16(sites[2].Port): "REJECT"})
	apps := make([]*udpApp, 20)
	var wg sync.WaitGroup
	for i := range apps {
		app := newUDPApp()
		apps[i] = app
		wg.Add(1)
		go func() {
			defer wg.Done()
			random := rand.New(rand.NewSource(int64(app.addr.Port)))
			for n := 0; n < 1500; n++ {
				app.send(sites[random.Intn(len(sites))], "x")
				if random.Intn(40) == 0 {
					app.closeFlow([]string{"A", "B"}[random.Intn(2)])
				}
				if random.Intn(20) == 0 {
					time.Sleep(time.Millisecond)
				}
				for len(app.got) > 0 {
					<-app.got
				}
			}
		}()
	}
	wg.Wait()
	for _, app := range apps {
		require.Eventually(t, func() bool {
			app.closeFlow("A")
			app.closeFlow("B")
			return app.source() == nil && app.sent.Load()-app.dropped.Load() < 10
		}, 10*time.Second, 5*time.Millisecond, "sent %d, let go %d", app.sent.Load(), app.dropped.Load())
	}
}
