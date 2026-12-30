package tunnel

import (
	"context"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/nat"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const (
	udpWaitingLimit = 2 * senderCapacity // packets of one socket that wait for their route
	udpDestsSweep   = 1024               // known destinations of one socket before idle ones are dropped
	udpSweepPause   = 10 * time.Second
	udpPeersLimit   = 8 * udpDestsSweep // known destinations before peers that write first are not added
)

// udpSource is a local socket. Each destination it sends to is matched by the
// rules on its own; those of one route share a flow, so the server sees them
// come from one address.
type udpSource struct {
	key string

	mu      sync.Mutex
	closed  bool
	dests   map[udpDest]*udpRoute
	flows   map[string]*udpFlow
	waiting int
	sweptAt time.Time

	processOnce sync.Once
	process     *C.Metadata
}

type udpDest struct {
	host string
	addr netip.AddrPort
}

func udpDestOf(metadata *C.Metadata) udpDest {
	return udpDest{host: metadata.Host, addr: metadata.AddrPort()}
}

// udpRoute is where packets to a destination go: to a flow or, until the rules
// are matched, to a queue.
type udpRoute struct {
	flow     *udpFlow
	queue    *packetSender
	sniffer  C.PacketSender // puts packets in the queue too
	queued   int
	lastUsed time.Time
	answered bool // the destination has written over the flow
}

// udpFlow is a packet connection over one proxy.
type udpFlow struct {
	name   string
	source *udpSource
	sender C.PacketSender
	pc     C.PacketConn
	ready  chan struct{} // closed when dialed, pc is nil if that failed
}

func newUDPSource(key string) *udpSource {
	return &udpSource{
		key:   key,
		dests: make(map[udpDest]*udpRoute),
		flows: make(map[string]*udpFlow),
	}
}

// Send returns false if the source is closed and the packet is left to the
// caller. It does not block.
func (s *udpSource) Send(packet C.PacketAdapter) bool {
	dest := udpDestOf(packet.Metadata())

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	route := s.dests[dest]
	if route != nil && route.flow != nil {
		route.lastUsed = time.Now()
		sender := route.flow.sender
		s.mu.Unlock()
		sender.Send(packet)
		return true
	}
	defer s.mu.Unlock()
	if s.waiting >= udpWaitingLimit {
		packet.Drop()
		return true
	}
	isNew := route == nil
	if isNew {
		s.sweepLocked()
		route = &udpRoute{queue: newPacketSender()}
		route.sniffer = route.queue
		if sniffingEnable && snifferDispatcher.Enable() {
			route.sniffer = snifferDispatcher.UDPSniff(packet, route.queue)
		}
		s.dests[dest] = route
	}
	route.queued++
	s.waiting++
	route.sniffer.Send(packet)
	if isNew {
		go s.match(dest, route, packet)
	}
	return true
}

// match finds the flow for a new destination and hands it the queue.
func (s *udpSource) match(dest udpDest, route *udpRoute, packet C.PacketAdapter) {
	flow := s.flowFor(route, packet)

	s.mu.Lock()
	defer s.mu.Unlock()
	if flow != nil && s.flows[flow.name] == flow {
		route.flow = flow
		route.lastUsed = time.Now()
		route.queue.moveTo(flow.sender)
	} else {
		s.forgetLocked(dest)
	}
	s.waiting -= route.queued
	route.sniffer.Close()
	route.sniffer, route.queue = nil, nil
	s.closeIfUnusedLocked()
}

func (s *udpSource) flowFor(route *udpRoute, packet C.PacketAdapter) *udpFlow {
	originMetadata := packet.Metadata()
	metadata := originMetadata.Clone() // don't modify PacketAdapter's metadata

	if err := route.sniffer.DoSniff(metadata); err != nil {
		log.Warnln("[UDP] DoSniff error: %s", err.Error())
		return nil
	}

	_ = preHandleMetadata(metadata) // error was pre-checked

	proxy, rule, err := matchMetadata(metadata, s.findProcess)
	if err != nil {
		log.Warnln("[UDP] Parse metadata failed: %s", err.Error())
		return nil
	}

	s.mu.Lock()
	flow, exist := s.flows[proxy.Name()]
	if !exist {
		flow = &udpFlow{name: proxy.Name(), source: s, sender: newPacketSender(), ready: make(chan struct{})}
		s.flows[flow.name] = flow
	}
	s.mu.Unlock()

	if !exist {
		if !flow.dial(proxy, rule, originMetadata, metadata, packet) {
			return nil
		}
		return flow
	}

	<-flow.ready
	if flow.pc == nil {
		return nil
	}
	target := metadata.Pure()
	if target.Host != "" {
		ctx, cancel := context.WithTimeout(context.Background(), C.DefaultUDPTimeout)
		defer cancel()
		if err := flow.pc.ResolveUDP(ctx, target); err != nil {
			log.Warnln("[UDP] Resolve Ip error: %s", err)
			return nil
		}
	}
	if !target.DstIP.IsValid() {
		log.Warnln("[UDP] Destination ip not valid: %#v", target)
		return nil
	}
	flow.sender.AddMapping(originMetadata, target)
	return flow
}

func (f *udpFlow) dial(proxy C.Proxy, rule C.Rule, originMetadata, metadata *C.Metadata, packet C.PacketAdapter) bool {
	defer close(f.ready)

	metadata.UDPRoute = f.name
	dialMetadata := metadata.Pure()
	ctx, cancel := context.WithTimeout(context.Background(), C.DefaultUDPTimeout)
	defer cancel()
	rawPc, err := retry(ctx, func(ctx context.Context) (C.PacketConn, error) {
		return proxy.ListenPacketContext(ctx, dialMetadata)
	}, func(err error) {
		logMetadataErr(metadata, rule, proxy, err)
	})
	if err != nil {
		f.source.mu.Lock()
		delete(f.source.flows, f.name)
		f.source.mu.Unlock()
		f.sender.Close()
		return false
	}
	logMetadata(metadata, rule, rawPc)

	f.pc = statistic.NewUDPTracker(rawPc, statistic.DefaultManager, metadata, rule, 0, 0, true)

	f.sender.AddMapping(originMetadata, dialMetadata)
	oAddrPort := dialMetadata.AddrPort()
	writeBackProxy := nat.NewWriteBackProxy(packet)

	go func() {
		defer f.close()
		handleUDPToLocal(writeBackProxy, f.pc, f.sender, oAddrPort, f.receivedFrom())
	}()
	go f.sender.Process(f.pc, writeBackProxy)
	return true
}

func (f *udpFlow) close() {
	f.sender.Close()
	_ = f.pc.Close()

	s := f.source
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.flows, f.name)
	for dest, route := range s.dests {
		if route.flow == f {
			s.forgetLocked(dest)
		}
	}
	s.closeIfUnusedLocked()
}

// receivedFrom returns a func to call with the address of each packet received.
// What goes to a peer goes the way the peer writes: over another route it would
// not know who answers. A destination that has answered on its route stays there.
func (f *udpFlow) receivedFrom() func(netip.AddrPort) {
	var (
		last   netip.AddrPort
		lastAt time.Time
	)
	return func(from netip.AddrPort) {
		now := time.Now()
		if from == last && now.Sub(lastAt) < udpTimeout/4 {
			return
		}
		last, lastAt = from, now
		s := f.source
		s.mu.Lock()
		defer s.mu.Unlock()
		dest := udpDest{addr: from}
		if s.flows[f.name] != f {
			return
		}
		route := s.dests[dest]
		switch {
		case route == nil:
			s.sweepLocked()
			if len(s.dests) < udpPeersLimit {
				s.dests[dest] = &udpRoute{flow: f, lastUsed: now, answered: true}
			}
		case route.flow == nil:
			last = netip.AddrPort{} // the next packet tells once the rules are matched
		case route.flow == f:
			route.lastUsed = now
			route.answered = true
		case !route.answered:
			route.flow = f
			route.lastUsed = now
			route.answered = true
		}
	}
}

// forgetLocked has the destination matched again. The TProxy socket that stands
// for it goes too: packets that come through it tell another inbound port.
func (s *udpSource) forgetLocked(dest udpDest) {
	delete(s.dests, dest)
	remote := dest.addr.String()
	if conn := natTable.GetForLocalConn(s.key, remote); conn != nil {
		natTable.DeleteForLocalConn(s.key, remote)
		_ = conn.Close()
	}
}

// sweepLocked forgets destinations not used for as long as an idle flow lives.
func (s *udpSource) sweepLocked() {
	if len(s.dests) < udpDestsSweep || time.Since(s.sweptAt) < udpSweepPause {
		return
	}
	s.sweptAt = time.Now()
	for dest, route := range s.dests {
		if route.flow != nil && time.Since(route.lastUsed) > udpTimeout {
			s.forgetLocked(dest)
		}
	}
}

func (s *udpSource) closeIfUnusedLocked() {
	if s.closed || len(s.flows) > 0 || len(s.dests) > 0 {
		return
	}
	s.closed = true
	closeAllLocalCoon(s.key)
	natTable.Delete(s.key)
}

// findProcess looks the process up once: it is the one of the socket.
func (s *udpSource) findProcess(metadata *C.Metadata) {
	s.processOnce.Do(func() {
		findProcess(metadata)
		s.process = metadata.Clone()
	})
	metadata.Process, metadata.ProcessPath, metadata.Uid = s.process.Process, s.process.ProcessPath, s.process.Uid
}
