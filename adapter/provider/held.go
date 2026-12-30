package provider

import (
	"context"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

// HeldAnswer is what a probe made by ProbeHeld found.
type HeldAnswer struct {
	held heldProbe
	// Known is false for a probe that found nothing out: it was cut short or
	// the network was switching. Steady: the node answered at its first try.
	Answered, Known, Steady bool
}

// ProbeHeld probes p as ProbeNode does but writes nothing to it: the caller
// decides what the probe means. The probe is its own, never one that another
// check has running: that one may have started before the doubt.
func ProbeHeld(ctx context.Context, p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], timeout time.Duration) *HeldAnswer {
	a := &HeldAnswer{}
	hc := &HealthCheck{ctx: ctx, timeout: timeout}
	outcome, result := hc.probeWith(p, url, expectedStatus, probeHow{hold: &a.held, own: true})
	a.Known = outcome != probeCancelled
	a.Answered = result != nil && result.OK()
	a.Steady = a.Answered && outcome == probePassed
	return a
}

// Replay writes what the probe found to the node.
func (a *HeldAnswer) Replay(url string) { a.held.replay(url) }
