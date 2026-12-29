package provider

import (
	"context"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	rand "github.com/metacubex/randv2"
)

const (
	// pathSamples is how many probes each of the two connections answers, in
	// turns: the quickest answer counts, a chance delay does not.
	pathSamples = 2
	// pathGain is how much quicker, in milliseconds and on top of a fifth, a
	// new connection has to be to take the place of the one in use.
	pathGain = 20
)

// pathLinger is about how long the new connection stays open unused when it
// is no better.
var pathLinger = time.Minute

// comparePaths compares, when it is due, the connection that carries the
// streams of p with a new one, and has the next streams go over the new one if
// that is quicker. The streams of now are left alone either way.
func comparePaths(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], timeout time.Duration, delay uint16) {
	checked, ok := p.(interface {
		PathCheck() *adapter.PathCheck
		Probing() bool
	})
	if !ok || checked.Probing() {
		return
	}
	node, ok := p.Adapter().(interface{ SpareConn() C.SpareConn })
	if !ok || !checked.PathCheck().Due(url, delay, time.Now()) {
		return
	}
	conns := node.SpareConn()
	if conns == nil {
		checked.PathCheck().End(url, false, 0, time.Now())
		return
	}
	go func() {
		now := uint16(0)
		defer func() { checked.PathCheck().End(url, true, now, time.Now()) }()
		probe := func(pin func(context.Context) context.Context) *C.ProbeResult {
			return probePinned(p, url, expectedStatus, timeout, pin)
		}
		var kept, spare *C.ProbeResult
		// The first probe over the new connection includes its handshake.
		if !probe(conns.Spare).OK() {
			conns.Drop()
			return
		}
		for i := 0; i < pathSamples; i++ {
			kept = quicker(kept, probe(conns.Kept))
			spare = quicker(spare, probe(conns.Spare))
		}
		if !worthMoving(kept, spare) {
			// A browser does not close a connection it has just used.
			time.AfterFunc(pathLinger/2+rand.N(pathLinger), conns.Drop)
			if kept != nil {
				now = kept.Delay
			}
			return
		}
		if !conns.Take() {
			return
		}
		now = spare.Delay
		if recorder, ok := p.(C.ProbeRecorder); ok && p.AliveForTestUrl(url) {
			recorder.RecordProbe(url, spare)
		}
		log.Infoln("[Проба] %s: новое соединение быстрее (%s, прежнее %s), новые запросы идут по нему", p.Name(), spare, keptReason(kept))
	}()
}

func keptReason(kept *C.ProbeResult) string {
	if kept == nil {
		return "не ответило"
	}
	return kept.String()
}

func quicker(best, next *C.ProbeResult) *C.ProbeResult {
	if !next.OK() || best != nil && best.Delay <= next.Delay {
		return best
	}
	return next
}

func worthMoving(kept, spare *C.ProbeResult) bool {
	if spare == nil {
		return false
	}
	return kept == nil || int(spare.Delay)+pathGain <= int(kept.Delay) && int(spare.Delay)*5 <= int(kept.Delay)*4
}

// probePinned is one probe of p that writes nothing to it. One that does not
// watch its deadline is left behind: closing its connection ends it.
func probePinned(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], timeout time.Duration, pin func(context.Context) context.Context) *C.ProbeResult {
	ctx, cancel := context.WithTimeout(pin(context.Background()), timeout+C.ProbeReserve)
	defer cancel()
	ctx, held := C.WithHeldProbe(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = p.URLTest(ctx, url, expectedStatus)
	}()
	select {
	case <-done:
		return held
	case <-time.After(timeout + C.ProbeReserve + probeAbandonGrace):
		return &C.ProbeResult{}
	}
}
