package provider

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/common/atomic"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/hidden"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/dlclark/regexp2"
	"github.com/metacubex/http"
	"golang.org/x/sync/errgroup"
)

type HealthCheckOption struct {
	URL      string
	Interval uint
}

type extraOption struct {
	expectedStatus utils.IntRanges[uint16]
	filters        map[string]struct{}
}

type HealthCheck struct {
	ctx       context.Context
	ctxCancel context.CancelFunc
	url       string
	extra     map[string]*extraOption
	mu        sync.Mutex
	proxies   []C.Proxy
	// replaced says the list changed since a round last took it; round is
	// closed when the running round ends, nil while none runs.
	replaced bool
	// changed has a token while the list replaced last waits for a round to
	// take it.
	changed        chan struct{}
	round          chan struct{}
	roundEnd       time.Time
	interval       time.Duration
	lazy           bool
	expectedStatus utils.IntRanges[uint16]
	lastTouch      atomic.TypedValue[time.Time]
	timeout        time.Duration
	// silentSince is when rounds began hearing from no node, zero while
	// the last round heard from one; only the running round reads and
	// writes it.
	silentSince time.Time
}

func (hc *HealthCheck) process() {
	ticker := time.NewTicker(hc.interval)
	go hc.check()
	for {
		select {
		case <-ticker.C:
			lastTouch := hc.lastTouch.Load()
			since := time.Since(lastTouch)
			if !hc.lazy || since < hc.interval {
				hc.check()
			} else {
				log.Debugln("Skip once health check because we are lazy")
			}
		case <-hc.ctx.Done():
			ticker.Stop()
			return
		}
	}
}

func (hc *HealthCheck) setProxies(proxies []C.Proxy) {
	hc.mu.Lock()
	hc.proxies = proxies
	hc.replaced = true
	select {
	case hc.changed <- struct{}{}:
	default:
	}
	hc.mu.Unlock()
}

// listReplaced reports that the running round's list is no longer the
// provider's: the nodes left in it have been replaced and are not probed.
func (hc *HealthCheck) listReplaced() bool {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	return hc.replaced
}

func (hc *HealthCheck) registerHealthCheckTask(url string, expectedStatus utils.IntRanges[uint16], filter string, interval uint) {
	url = strings.TrimSpace(url)
	if len(url) == 0 || url == hc.url {
		log.Debugln("ignore invalid health check url: %s", url)
		return
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	// if the provider has not set up health checks, then modify it to be the same as the group's interval
	if hc.interval == 0 {
		hc.interval = time.Duration(interval) * time.Second
	}

	if hc.extra == nil {
		hc.extra = make(map[string]*extraOption)
	}

	// prioritize the use of previously registered configurations, especially those from provider
	if _, ok := hc.extra[url]; ok {
		// provider default health check does not set filter
		if url != hc.url && len(filter) != 0 {
			splitAndAddFiltersToExtra(filter, hc.extra[url])
		}

		log.Debugln("health check url: %s exists", url)
		return
	}

	option := &extraOption{filters: map[string]struct{}{}, expectedStatus: expectedStatus}
	splitAndAddFiltersToExtra(filter, option)
	hc.extra[url] = option
}

func splitAndAddFiltersToExtra(filter string, option *extraOption) {
	filter = strings.TrimSpace(filter)
	if len(filter) != 0 {
		for _, regex := range strings.Split(filter, "`") {
			regex = strings.TrimSpace(regex)
			if len(regex) != 0 {
				option.filters[regex] = struct{}{}
			}
		}
	}
}

func (hc *HealthCheck) auto() bool {
	return hc.interval != 0
}

func (hc *HealthCheck) touch() {
	hc.lastTouch.Store(time.Now())
}

// check runs a round over the nodes, or waits for the one running. A list
// replaced by a provider update meanwhile is taken by that round before it
// ends, so the new nodes are probed without waiting for the next interval. A
// round that ended less than a second ago stands for a new one, unless the
// list changed since.
func (hc *HealthCheck) check() {
	hc.mu.Lock()
	if done := hc.round; done != nil {
		hc.mu.Unlock()
		<-done
		return
	}
	if len(hc.proxies) == 0 || (!hc.replaced && time.Since(hc.roundEnd) < time.Second) {
		hc.mu.Unlock()
		return
	}
	done := make(chan struct{})
	hc.round = done
	for len(hc.proxies) > 0 && hc.ctx.Err() == nil {
		proxies := hc.proxies
		hc.replaced = false
		select {
		case <-hc.changed:
		default:
		}
		hc.mu.Unlock()
		hc.runRound(proxies)
		hc.mu.Lock()
		if !hc.replaced {
			break
		}
	}
	hc.round, hc.roundEnd = nil, time.Now()
	hc.mu.Unlock()
	close(done)
}

const roundHoldStep = 250 * time.Millisecond

// roundHoldLimit is the longest a round waits for the probe hold to end: a
// wake-up or a network change holds probes for seconds, a network that keeps
// flapping would keep extending the hold.
var roundHoldLimit = 30 * time.Second

// awaitProbeHold has a round start its probes once the probe hold is over. A
// probe begun under the hold that fails is set aside as saying nothing, so a
// round started in the hold's last moments heard only from the nodes queued
// past its end and judged the network by them alone.
func (hc *HealthCheck) awaitProbeHold() {
	limit := time.NewTimer(roundHoldLimit)
	defer limit.Stop()
	for C.ProbeHolding(time.Now()) {
		step := time.NewTimer(roundHoldStep)
		select {
		case <-step.C:
		case <-limit.C:
			step.Stop()
			return
		case <-hc.ctx.Done():
			step.Stop()
			return
		}
	}
}

func (hc *HealthCheck) runRound(all []C.Proxy) {
	hc.awaitProbeHold()
	hc.forgetOldSilence()
	proxies, head := C.ProbeFirstOrder(all)
	id := utils.NewUUIDV4().String()
	log.Debugln("Start New Health Checking {%s}", id)
	b := new(errgroup.Group)
	b.SetLimit(10)

	option := &extraOption{filters: nil, expectedStatus: hc.expectedStatus}
	tally := &probeTally{down: map[string]string{}}
	// The nodes the groups use go first on every URL: a group with a URL of
	// its own (an extra one) ranks its nodes by that URL, not the provider's.
	// They book their turns to their hosts before the rest is started, or
	// a node of the same host started later could take the first turn.
	booked := &sync.WaitGroup{}
	for _, part := range [][]C.Proxy{proxies[:head], proxies[head:]} {
		part = alternateHosts(part)

		// execute default health check
		hc.execute(b, part, hc.url, id, option, tally, booked)

		// execute extra health check
		for url, option := range hc.extra {
			hc.execute(b, part, url, id, option, tally, booked)
		}
		if booked != nil {
			booked.Wait()
			booked = nil
		}
	}
	_ = b.Wait()
	if stalls := tally.recovered.Load() + tally.stalled.Load(); stalls > 1 {
		log.Warnln("[Проба] за проверку первая проба зависла или оборвалась у %d из %d узлов: повторная прошла у %d, не прошла у %d",
			stalls, tally.total.Load(), tally.recovered.Load(), tally.stalled.Load())
	}
	hc.lookAgain(proxies, tally)
	if tally.answered.Load() > 0 {
		hc.silentSince = time.Time{}
	}
	tally.reportDown(len(proxies))
	log.Debugln("Finish A Health Checking {%s}", id)
}

// forgetOldSilence starts the count of silence anew when a scheduled round was
// missed since the last one: rounds of an unused provider are skipped, and
// nobody knows whether the network was there meanwhile.
func (hc *HealthCheck) forgetOldSilence() {
	missed := hc.interval * 3 / 2
	if missed == 0 {
		missed = roundSilenceLimit
	}
	if time.Since(hc.roundEnd) > missed {
		hc.silentSince = time.Time{}
	}
}

func (hc *HealthCheck) execute(b *errgroup.Group, proxies []C.Proxy, url, uid string, option *extraOption, tally *probeTally, booked *sync.WaitGroup) {
	url = strings.TrimSpace(url)
	if len(url) == 0 {
		log.Debugln("Health Check has been skipped due to testUrl is empty, {%s}", uid)
		return
	}

	var filterReg *regexp2.Regexp
	var expectedStatus utils.IntRanges[uint16]
	if option != nil {
		expectedStatus = option.expectedStatus
		if len(option.filters) != 0 {
			filters := make([]string, 0, len(option.filters))
			for filter := range option.filters {
				filters = append(filters, filter)
			}

			filterReg = regexp2.MustCompile(strings.Join(filters, "|"), regexp2.None)
		}
	}

	for _, proxy := range proxies {
		// Скрытые клиентом узлы не проверяются (component/hidden).
		if hidden.Hides(proxy) {
			continue
		}

		// skip proxies that do not require health check
		if filterReg != nil {
			if match, _ := filterReg.MatchString(proxy.Name()); !match {
				continue
			}
		}

		p := proxy
		probeHC, booked := hc, booked
		release := func() {}
		if booked != nil {
			// The probe tells the round once it has booked its turn to the
			// host, or once it needs none (shared, cancelled).
			var once sync.Once
			booked.Add(1)
			release = func() { once.Do(booked.Done) }
			probeHC = &HealthCheck{ctx: C.WithProbeBooked(hc.ctx, release), timeout: hc.timeout}
		}
		b.Go(func() error {
			defer release()
			if hc.listReplaced() {
				// The round takes the new list next.
				return nil
			}
			probeHC.checkOne(p, url, uid, expectedStatus, tally)
			return nil
		})
	}
}

// checkOne probes one node for a round and counts the outcome.
func (hc *HealthCheck) checkOne(p C.Proxy, url, uid string, expectedStatus utils.IntRanges[uint16], tally *probeTally) {
	log.Debugln("Health Checking, proxy: %s, url: %s, id: {%s}", p.Name(), url, uid)
	// A node that was already dead stalls every round: it says nothing
	// about the local side, which is what the round's count is about.
	wasAlive := p.AliveForTestUrl(url)
	// The failure of a live node waits for the end of the round: see
	// lookAgain.
	var hold *heldProbe
	if wasAlive {
		hold = &heldProbe{}
	}
	outcome, result := hc.probeWith(p, url, expectedStatus, probeHow{hold: hold})
	if outcome == probePassed || outcome == probeRecovered || outcome == probeShared && result != nil && result.OK() {
		tally.answered.Add(1)
	}
	if outcome == probeCancelled {
		return
	}
	// A node another group's check is on is a node this round asked too: the
	// two or more it takes to blame the network.
	tally.askedNode(p)
	if outcome == probeShared {
		return
	}
	tally.total.Add(1)
	switch outcome {
	case probeRecovered:
		tally.recovered.Add(1)
	case probeStalled:
		if wasAlive {
			tally.stalled.Add(1)
		}
	}
	if hold != nil {
		if outcome == probeStalled {
			tally.holdBack(heldNode{p: p, url: url, expectedStatus: expectedStatus, hold: hold})
		} else {
			hold.replay(url)
		}
	}
	if outcome == probePassed && result != nil {
		comparePaths(p, url, expectedStatus, hc.timeout, result.Delay)
	}
	if wasAlive && !p.AliveForTestUrl(url) {
		tally.noteDown(p.Name(), result)
	}
	if hold != nil && outcome == probeStalled {
		log.Debugln("Health Checked, proxy: %s, url: %s, не ответил, пометка пока прежняя uid: {%s}", p.Name(), url, uid)
		return
	}
	log.Debugln("Health Checked, proxy: %s, url: %s, alive: %t, delay: %d ms uid: {%s}", p.Name(), url, p.AliveForTestUrl(url), p.LastDelayForTestUrl(url), uid)
}

// roundRetryDelay is how long a round that heard from no node waits before it
// probes them again: a network that was switching or waking up is back by
// then, one that is gone is still gone.
var roundRetryDelay = 30 * time.Second

// roundSilenceLimit is how long rounds may hear from no node, their retries
// included, before what they find is recorded: an outage of the device's
// network (a phone waking up on a weak mobile network) lasts minutes, and
// marking every node dead for it is false; a network that cuts the nodes off
// for longer does make them unreachable.
var roundSilenceLimit = 10 * time.Minute

// heldNode is a live node whose probe failed in a round, with what the probe
// would have written to it.
type heldNode struct {
	p              C.Proxy
	url            string
	expectedStatus utils.IntRanges[uint16]
	hold           *heldProbe
}

// lookAgain decides about the live nodes whose probes failed in the round. A
// stall of the device's network for a few seconds at the round's time (Wi-Fi
// to LTE, a laptop waking up) fails every probe in flight: the nodes probed
// first, the ones the groups use, fail while the later ones pass. If any node
// of the round answered, the network was there: each of them is probed once
// more, a whole probe over a new connection, and only that probe is recorded.
// If none did and there were two or more, it is the network of the device:
// nothing is recorded, they are probed again after roundRetryDelay. If one
// answers then, what the retry found is recorded; if none does, nothing is,
// until the nodes have been silent for roundSilenceLimit. A round of one node
// says nothing about the network: its result stands.
func (hc *HealthCheck) lookAgain(order []C.Proxy, tally *probeTally) {
	held := tally.held
	if len(held) == 0 {
		return
	}
	silent := tally.answered.Load() == 0
	if silent {
		if len(tally.asked) < 2 {
			for _, node := range held {
				node.hold.replay(node.url)
				if !node.p.AliveForTestUrl(node.url) {
					tally.noteDown(node.p.Name(), lastResult(node.hold))
				}
			}
			return
		}
		if hc.silentSince.IsZero() {
			hc.silentSince = time.Now()
		}
		log.Warnln("[Проба] плановая проверка: не ответил ни один узел — похоже, нет сети, проверка повторится")
		if hc.listReplaced() {
			// The round takes the new list next.
			return
		}
		timer := time.NewTimer(roundRetryDelay)
		select {
		case <-timer.C:
		case <-hc.changed:
			// So it does when the list is replaced during the wait.
			timer.Stop()
			return
		case <-hc.ctx.Done():
			timer.Stop()
			return
		}
	}
	rank := make(map[C.Proxy]int, len(order))
	for i, p := range order {
		rank[p] = i
	}
	sort.SliceStable(held, func(i, j int) bool { return rank[held[i].p] < rank[held[j].p] })
	type retried struct {
		node    heldNode
		hold    *heldProbe
		outcome probeOutcome
		result  *C.ProbeResult
	}
	tries := make([]retried, len(held))
	b := new(errgroup.Group)
	b.SetLimit(10)
	for i, node := range held {
		i, node := i, node
		b.Go(func() error {
			try := retried{node: node, outcome: probeCancelled}
			defer func() { tries[i] = try }()
			if hc.listReplaced() {
				return nil
			}
			how := probeHow{fresh: true}
			if silent {
				// What the retry of a silent round finds waits until it is
				// known whether any node answered it.
				try.hold = &heldProbe{}
				how.hold = try.hold
			}
			try.outcome, try.result = hc.probeWith(node.p, node.url, node.expectedStatus, how)
			return nil
		})
	}
	_ = b.Wait()
	if silent {
		heard := false
		for _, try := range tries {
			if try.outcome != probeCancelled && farSideAnswered(try.result) {
				heard = true
				break
			}
		}
		if heard {
			tally.answered.Add(1)
		} else if silence := time.Since(hc.silentSince); silence < roundSilenceLimit {
			log.Warnln("[Проба] плановая проверка: при повторе тоже не ответил ни один узел — похоже, нет сети, пометки не меняются")
			return
		} else {
			log.Warnln("[Проба] плановая проверка: ни один узел не отвечает %s подряд — пометки записываются", silence.Round(time.Second))
		}
	}
	for _, try := range tries {
		if try.outcome == probeCancelled {
			continue
		}
		if try.hold != nil {
			try.hold.replay(try.node.url)
		}
		if try.node.p.AliveForTestUrl(try.node.url) {
			log.Debugln("[Проба] %s: в проверке не ответил, при повторном заходе ответил: %s", try.node.p.Name(), probeReason(try.result))
		} else {
			tally.noteDown(try.node.p.Name(), try.result)
		}
	}
}

// farSideAnswered reports whether a probe got an answer from the other side
// of the network, a failed one too: a refused connection or a status code
// shows the device's network works, a timeout does not.
func farSideAnswered(r *C.ProbeResult) bool {
	return r != nil && r.Held && (r.OK() || r.Stage == C.ProbeStageStatus || N.IsConnRefused(r.Err))
}

// heldProbe keeps what a probe writes to a node, for the round to write once
// it knows what the probe means. One probe writes to it, from one goroutine.
type heldProbe struct {
	to      C.ProbeRecorder
	results []*C.ProbeResult
	soft    []time.Time
}

func (h *heldProbe) RecordProbe(_ string, result *C.ProbeResult) {
	h.results = append(h.results, result)
}

func (h *heldProbe) RecordSoftFailure(_ string, at time.Time) {
	h.soft = append(h.soft, at)
}

func (h *heldProbe) LastProbeElapsed(url string) time.Duration {
	return h.to.LastProbeElapsed(url)
}

// replay writes what the probe found to the node, in the order it found it.
func (h *heldProbe) replay(url string) {
	if h.to == nil {
		return
	}
	for _, at := range h.soft {
		h.to.RecordSoftFailure(url, at)
	}
	for _, result := range h.results {
		h.to.RecordProbe(url, result)
	}
}

func lastResult(h *heldProbe) *C.ProbeResult {
	if len(h.results) == 0 {
		return nil
	}
	return h.results[len(h.results)-1]
}

// alternateHosts orders proxies so that nodes of one host do not stand in a
// row: a round runs ten probes at a time, and probes to one host are spaced
// out, so a row of them held all ten places while waiting for their turns
// and the nodes of other hosts waited behind them. The order within a host
// is kept.
func alternateHosts(proxies []C.Proxy) []C.Proxy {
	if len(proxies) < 3 {
		return proxies
	}
	var hosts []string
	byHost := map[string][]C.Proxy{}
	for _, p := range proxies {
		host := C.ProbeHostOf(p)
		if _, ok := byHost[host]; !ok {
			hosts = append(hosts, host)
		}
		byHost[host] = append(byHost[host], p)
	}
	if len(hosts) == len(proxies) || len(hosts) == 1 {
		return proxies
	}
	ordered := make([]C.Proxy, 0, len(proxies))
	for len(ordered) < len(proxies) {
		for _, host := range hosts {
			if rest := byHost[host]; len(rest) > 0 {
				ordered = append(ordered, rest[0])
				byHost[host] = rest[1:]
			}
		}
	}
	return ordered
}

// probeHedgeDelay is how long the first probe gets before a second one is
// started beside it: long enough for a healthy node to answer and never see a
// second probe, short enough that a node whose first probe stalled is judged
// within about one timeout after it, not two timeouts.
const probeHedgeDelay = time.Second

// ProbeHedgeDelay is probeHedgeDelay for callers of ProbeNode that budget a
// probe: given ProbeHedgeDelay, its timeout and C.ProbeReserve, it ends with
// its verdict before that deadline, the wait for its turn to the host
// included; probeAbandonGrace more when a connection does not end by its
// deadline, and then the probe found nothing out. A second try that starts
// after the hedge delay keeps its whole timeout only with ProbeReserve more:
// the first try may have waited that long for its turn.
const ProbeHedgeDelay = probeHedgeDelay

// probeHedgeGrace is how long the first probe still gets once the second one
// has answered. A lost connect packet is resent about when the second probe
// starts, and then both answer at nearly the same moment: the first one is
// only slower, not failed, and must not cost the node a failure in its history.
const probeHedgeGrace = 250 * time.Millisecond

// probeAbandonGrace is how long a probe may run past its deadline before it
// is counted as failed without its answer.
const probeAbandonGrace = time.Second

// hedgeAt is when a live node whose last probe took elapsed gets its second
// probe beside a first one that has not answered. A quick node gets it at the
// hedge delay, or at half the timeout if it keeps shared connections (keeps):
// a new stream of such a node opens no new connection, so there is no lost
// connect packet to hedge against early, and the second probe sets its
// connections aside. It has to answer a stall, not a slow moment under load.
// A slow node (the whole probe counts: the dial and the
// handshake, not only the unified delay) gets it at twice its usual time, so
// that a normal answer comes before it and one probe a round is enough, but
// never so late that the second probe has less than one and a half of that
// time left before the hedge delay and a timeout. The second probe has a
// timeout of its own; probeEnd cuts it short only after a hedge later than the
// hedge delay and ProbeReserve less the margin (a slow node at a timeout over
// about 5 s), and even then leaves it more than that time and a half.
// A slow node that keeps shared
// connections gets it no earlier than at half the timeout either, within
// that same bound, so that it never has its connections set aside sooner
// than a quicker node would.
func (hc *HealthCheck) hedgeAt(elapsed time.Duration, keeps bool) time.Duration {
	if elapsed < probeHedgeDelay {
		if keeps && hc.timeout/2 > probeHedgeDelay {
			return hc.timeout / 2
		}
		return probeHedgeDelay
	}
	at := 2 * elapsed
	latest := probeHedgeDelay + hc.timeout - elapsed*3/2
	if latest < at {
		at = latest
	}
	if keeps {
		half := hc.timeout / 2
		if latest < half {
			half = latest
		}
		if at < half {
			at = half
		}
	}
	if at < probeHedgeDelay {
		at = probeHedgeDelay
	}
	return at
}

type probeOutcome int

const (
	probeCancelled probeOutcome = iota
	probeShared                 // another group's check of the same node was already running
	probePassed
	probeRecovered // the first probe stalled, the second passed
	probeStalled   // both probes failed
	probeFailed    // failed with no second probe: the node was dead, or the probe URL cannot be used
)

// probeTally counts the outcomes of one health check round. Many nodes stalling
// on their first probe in the same round point at the local side (network,
// DNS, the way to the servers) rather than at the nodes.
type probeTally struct {
	total, recovered, stalled atomic.Int32
	// answered counts the probes some node answered: the network was there.
	answered atomic.Int32

	// down are the nodes the round took down, reported in one line: when the
	// network is gone every node goes down, and a line per node buries the log.
	mu   sync.Mutex
	down map[string]string // node name: why its probe failed
	held []heldNode        // live nodes whose probes failed, not recorded yet
	// asked are the nodes the round has an outcome of, on any URL.
	asked map[C.Proxy]struct{}
}

func (t *probeTally) askedNode(p C.Proxy) {
	t.mu.Lock()
	if t.asked == nil {
		t.asked = map[C.Proxy]struct{}{}
	}
	t.asked[p] = struct{}{}
	t.mu.Unlock()
}

func (t *probeTally) holdBack(node heldNode) {
	t.mu.Lock()
	t.held = append(t.held, node)
	t.mu.Unlock()
}

func (t *probeTally) noteDown(name string, result *C.ProbeResult) {
	t.mu.Lock()
	t.down[name] = probeReason(result)
	t.mu.Unlock()
}

func (t *probeTally) reportDown(nodes int) {
	if len(t.down) == 0 {
		return
	}
	names := make([]string, 0, len(t.down))
	for name := range t.down {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		names[i] = name + " (" + t.down[name] + ")"
	}
	if len(names) > 5 {
		names = append(names[:5], fmt.Sprintf("и ещё %d", len(names)-5))
	}
	log.Warnln("[Проба] перестали отвечать %d из %d узлов: %s", len(t.down), nodes, strings.Join(names, ", "))
}

func probeReason(result *C.ProbeResult) string {
	if result == nil {
		return "нет ответа"
	}
	return result.String()
}

// probeFlights are the node probes in progress, by node, URL and expected
// status. A node that stands in several groups was probed once per group in
// the same round; now the first group probes it and the others take the
// outcome of that probe, which is already in the shared history.
var probeFlights = struct {
	sync.Mutex
	m map[string]*probeFlight
}{m: map[string]*probeFlight{}}

type probeFlight struct {
	done    chan struct{}
	body    bool
	outcome probeOutcome
	result  *C.ProbeResult
}

// takes reports whether a probe that reads the whole body or not (body) takes
// the verdict of flight. A probe that stopped at the headers says nothing of a
// cut body: a round waits for it and then probes the node itself.
func (flight *probeFlight) takes(body bool) bool {
	return flight.outcome != probeCancelled && (flight.body || !body)
}

func probeFlightKey(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) string {
	return fmt.Sprintf("%p|%s|%s", p, url, expectedStatus.String())
}

// probeRun is one URLTest running in the background in held mode.
type probeRun struct {
	// fresh: the connections the node kept were set aside before this probe,
	// it went over a new one.
	fresh   atomic.Bool
	started time.Time
	result  *C.ProbeResult
	done    chan struct{}
	cancel  context.CancelFunc
}

func (r *probeRun) finished() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// startProbe waits for the probe's start slot (probes to one host are spaced
// out) and then runs the probe in the background: the hedge timer of the
// caller counts from the probe's own start, not from the wait for the slot.
// first is the probe this one is the second of, nil for the first. fresh sets
// the connections the node keeps aside before the probe.
func (hc *HealthCheck) startProbe(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], first *probeRun, fresh bool) *probeRun {
	hedge := first != nil
	deadline := time.Now().Add(hc.timeout)
	var end time.Time
	if hedge {
		// The second probe has a timeout of its own from its start: one
		// resent packet on a slow link must not cost it the answer. The
		// probe as a whole still ends by probeEnd.
		end = hc.probeEnd(first.started)
	}
	base, cancel := context.WithCancel(hc.ctx)
	if hedge {
		// A caller that paced its probe paced the first one only.
		base = C.UnmarkProbePaced(base)
	}
	run := &probeRun{result: &C.ProbeResult{}, done: make(chan struct{}), cancel: cancel}
	// turn waits for the probe's turn to the host, and the probe's time
	// starts after it. A check without a deadline, the scheduled check, waits
	// for the turn in full: cut short, the probes that did not fit went out
	// together. A caller's deadline bounds the whole probe: the wait takes up
	// to ProbeReserve, which callers budget for it, and leaves the hedge
	// delay, a timeout and the margin. Taken out of the probe's own time, as
	// it was, it was cut to nothing at a timeout of ProbeReserve or less, and
	// a node asked about with its witnesses on one host sent them all at once.
	until, bounded := hc.ctx.Deadline()
	turn := func() error {
		if hedge {
			// The second probe waits for its turn only as long as it keeps
			// its whole timeout before the end, and then takes what is left.
			limit := time.Until(end) - hc.timeout
			if limit < 0 {
				limit = 0
			}
			if err := C.ProbePaceWithin(base, C.ProbeHostOf(p), limit); err != nil {
				return err
			}
			if deadline = time.Now().Add(hc.timeout); deadline.After(end) {
				deadline = end
			}
			return nil
		}
		limit := time.Duration(-1)
		if bounded {
			limit = C.ProbeReserve
			if latest := time.Until(until) - probeHedgeDelay - hc.timeout - probeEndMargin; latest < limit {
				limit = latest
			}
			if limit < 0 {
				limit = 0
			}
		}
		if err := C.ProbePaceWithin(base, C.ProbeHostOf(p), limit); err != nil {
			return err
		}
		deadline = time.Now().Add(hc.timeout)
		return nil
	}
	if !hedge && turn() != nil {
		// The check was cancelled while the probe waited for its turn:
		// nothing ran, the result stays unheld.
		run.started = time.Now()
		close(run.done)
		return run
	}
	ctx, held := C.WithHeldProbe(C.MarkProbePaced(base))
	run.started = time.Now()
	run.result = held
	var once sync.Once
	finish := func(stuck *C.ProbeResult) {
		once.Do(func() {
			if stuck != nil {
				run.result = stuck
			}
			close(run.done)
		})
	}
	go func() {
		defer finish(nil)
		// The second probe waits for its turn in the background: an answer to
		// the first one that comes meanwhile is taken at once. A wait that is
		// cut short leaves the result unheld.
		if hedge && turn() != nil {
			return
		}
		ctx, stop := context.WithDeadline(ctx, deadline)
		defer stop()
		var note *C.ConnNote
		if fresh && p.Type() == C.Vless && keepsConns(p) {
			ctx, note = C.WithConnNote(ctx)
		}
		// A connection that does not watch its deadline keeps its probe running
		// past it: the probe counts as failed then, or it would hold the node, the
		// check round and every later probe of the node until the core restarts.
		abandon := time.AfterFunc(time.Until(deadline)+probeAbandonGrace, func() {
			// Under the probe hold it says nothing about the node, as in URLTest.
			if C.ProbeHolding(run.started) || C.ProbeHolding(time.Now()) {
				finish(&C.ProbeResult{})
				return
			}
			finish(&C.ProbeResult{
				Held:    true,
				Time:    time.Now(),
				Err:     errProbeStuck,
				Stage:   C.ProbeStageStuck,
				Elapsed: time.Since(run.started),
				Conn:    note.Tell(run.fresh.Load()),
			})
		})
		defer abandon.Stop()
		// Two probes of a node that keeps one connection for all its streams
		// fail together when that connection is stuck, whatever the server is
		// like: the second one goes over a new connection, and so does the
		// only probe of a dead node, or it could not answer over a stuck one.
		if fresh {
			run.fresh.Store(retireConns(p))
		}
		_, _ = p.URLTest(ctx, url, expectedStatus)
		if !held.OK() {
			held.Conn = note.Tell(run.fresh.Load())
		}
	}()
	return run
}

// probeEndMargin is how long before the end of a probe its verdict is due: an
// answer of the second probe may still wait probeHedgeGrace for the first.
const probeEndMargin = probeHedgeGrace

// probeEnd is when a probe whose first try started at started ends at the
// latest, its second try included: the hedge delay, a timeout and
// ProbeReserve after that start, less the margin, and never past the caller's
// deadline less the margin. Within it the second try has its own timeout: it
// is cut short only when it starts so late that a whole timeout does not fit.
func (hc *HealthCheck) probeEnd(started time.Time) time.Time {
	end := started.Add(probeHedgeDelay + hc.timeout + C.ProbeReserve - probeEndMargin)
	if until, ok := hc.ctx.Deadline(); ok && until.Add(-probeEndMargin).Before(end) {
		end = until.Add(-probeEndMargin)
	}
	return end
}

// retireConns has the streams p opens next go over new connections and
// reports whether p kept any; the streams of now go on over theirs.
func retireConns(p C.Proxy) bool {
	r, ok := p.Adapter().(interface{ RetireConns() bool })
	return ok && r.RetireConns()
}

// keepsConns reports whether p carries all its streams over connections it
// keeps.
func keepsConns(p C.Proxy) bool {
	k, ok := p.Adapter().(interface{ KeepsConns() bool })
	return ok && k.KeepsConns()
}

// probe tests p and records the result. A live node whose probe has not
// answered within the hedge delay, or failed, gets a second probe started
// beside it: the node is alive if either answers, and the stalled probe is
// kept in its history so url-test ranks the node below steady ones. Two failed
// probes mark the node dead, a dead node is probed once, and a probe URL that
// cannot be used is not retried. The result returned is the recorded one that
// decided the outcome, nil if none was.
func (hc *HealthCheck) probe(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (probeOutcome, *C.ProbeResult) {
	return hc.probeWith(p, url, expectedStatus, probeHow{})
}

// probeHow is what a round asks of a probe beyond the usual.
type probeHow struct {
	// hold keeps what the probe would write to the node.
	hold *heldProbe
	// fresh has the first try of a node that keeps shared connections go
	// over a new one too.
	fresh bool
	// own has the node probed even while another check probes it, with
	// nothing shared either way.
	own bool
}

func (hc *HealthCheck) probeWith(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], how probeHow) (probeOutcome, *C.ProbeResult) {
	recorder, ok := p.(C.ProbeRecorder)
	if !ok {
		ctx, cancel := context.WithTimeout(hc.ctx, hc.timeout)
		defer cancel()
		_, _ = p.URLTest(ctx, url, expectedStatus)
		return probePassed, nil
	}
	if how.hold != nil {
		how.hold.to = recorder
		recorder = how.hold
	}

	if how.own {
		return hc.probeOnce(p, recorder, url, expectedStatus, how.fresh)
	}

	key := probeFlightKey(p, url, expectedStatus)
	body := C.ProbeBody(hc.ctx) && adapter.URLTestConfigNow().Method == http.MethodGet
	for {
		probeFlights.Lock()
		flight, running := probeFlights.m[key]
		if !running {
			break
		}
		probeFlights.Unlock()
		// Waiting for another probe of the node books no turn to its host,
		// unless this one probes the node itself after it.
		if flight.body || !body {
			C.ProbeBooked(hc.ctx)
		}
		select {
		case <-flight.done:
		case <-hc.ctx.Done():
			return probeCancelled, nil
		}
		// A probe cancelled with its own caller (another check, a client's
		// round) found nothing out: this one probes the node itself.
		if flight.takes(body) {
			log.Debugln("[Проба] %s: проба уже шла у другой группы, взят её результат", p.Name())
			return probeShared, flight.result
		}
	}
	flight := &probeFlight{done: make(chan struct{}), body: body}
	probeFlights.m[key] = flight
	probeFlights.Unlock()
	outcome, result := hc.probeOnce(p, recorder, url, expectedStatus, how.fresh)
	probeFlights.Lock()
	delete(probeFlights.m, key)
	probeFlights.Unlock()
	flight.outcome, flight.result = outcome, result
	close(flight.done)
	return outcome, result
}

// probeOnce is the probe itself, with the hedge; probe wraps it so that one
// node is probed once at a time whichever groups ask.
func (hc *HealthCheck) probeOnce(p C.Proxy, recorder C.ProbeRecorder, url string, expectedStatus utils.IntRanges[uint16], fresh bool) (probeOutcome, *C.ProbeResult) {
	// The second probe guards a live node against a false verdict; a dead
	// node has none to lose, and every live node gets it, the slow ones too.
	alive := p.AliveForTestUrl(url)
	keeps := keepsConns(p)
	hedgeAt := hc.hedgeAt(recorder.LastProbeElapsed(url), keeps)
	first := hc.startProbe(p, url, expectedStatus, nil, (fresh || !alive) && keeps)
	defer first.cancel()
	// The hedge delay counts from the probe's own start, not from its wait
	// for a turn to the host.
	hedge := time.NewTimer(hedgeAt)
	defer hedge.Stop()
	stalled := hedge.C
	if !alive {
		stalled = nil
	}

	select {
	case <-first.done:
		if hc.ctx.Err() != nil || !first.result.Held {
			return probeCancelled, nil
		}
		if first.result.OK() {
			recorder.RecordProbe(url, first.result)
			return probePassed, first.result
		}
		if !first.result.Retryable() || !alive {
			// An unusable probe URL or a dead node: no second probe.
			log.Debugln("[Проба] %s: не отвечает (%s)", p.Name(), first.result)
			recorder.RecordProbe(url, first.result)
			return probeFailed, first.result
		}
		// A quick failure that may be a lost packet: the second probe still
		// waits out the hedge delay rather than repeating the failure at once.
		// A failure after it (a slow node's, before its later hedge) gets the
		// second probe at once. Elapsed time, not Stop: with the timers of
		// Go 1.23 and later, Stop on a timer that fired unread still reports
		// true.
		if wait := probeHedgeDelay - time.Since(first.started); wait > 0 {
			hedge.Stop()
			hedge.Reset(wait)
			select {
			case <-hedge.C:
			case <-hc.ctx.Done():
				return probeCancelled, nil
			}
		}
	case <-stalled:
	case <-hc.ctx.Done():
		return probeCancelled, nil
	}

	second := hc.startProbe(p, url, expectedStatus, first, true)
	defer second.cancel()
	// A closed channel is always ready: once a probe has reported, its channel
	// is set aside so the select waits for the other one.
	firstDone, secondDone := first.done, second.done
	var grace <-chan time.Time
	graceOver := false
	for {
		select {
		case <-firstDone:
			firstDone = nil
		case <-secondDone:
			secondDone = nil
		case <-grace:
			grace, graceOver = nil, true
		case <-hc.ctx.Done():
			return probeCancelled, nil
		}
		if hc.ctx.Err() != nil {
			return probeCancelled, nil
		}
		if first.finished() && first.result.Held && first.result.OK() {
			// The node answered its own probe, only slower than the hedge;
			// the second probe is dropped, its outcome decides nothing.
			recorder.RecordProbe(url, first.result)
			return probePassed, first.result
		}
		if second.finished() && second.result.Held && second.result.OK() {
			if !first.finished() && !graceOver {
				if grace == nil {
					timer := time.NewTimer(probeHedgeGrace)
					defer timer.Stop()
					grace = timer.C
				}
				continue
			}
			// A first probe whose failure was set aside (the network was
			// switching) is no failure of the node.
			// A first probe of a node whose kept connections the second one
			// set aside went over a connection that was stuck or broken:
			// hanging or failed, it says nothing about the node itself.
			if !second.fresh.Load() && (!first.finished() || first.result.Held) {
				recorder.RecordSoftFailure(url, first.started)
			}
			recorder.RecordProbe(url, second.result)
			log.Debugln("[Проба] %s: первая проба не ответила за %d мс, повторная прошла: %s",
				p.Name(), time.Since(first.started).Milliseconds(), second.result)
			return probeRecovered, second.result
		}
		if first.finished() && second.finished() {
			if !first.result.Held || !second.result.Held {
				return probeCancelled, nil
			}
			// One round, one failure in the history: url-test counts recent
			// failures, and two records of one outage would double its penalty.
			log.Debugln("[Проба] %s: не отвечает (%s), повторная проба тоже (%s)", p.Name(), first.result, second.result)
			recorder.RecordProbe(url, second.result)
			if !second.result.Retryable() {
				return probeFailed, second.result
			}
			return probeStalled, second.result
		}
	}
}

// ProbeNode probes p the way the scheduled health check does: a second probe
// beside a stalled first one, a failure confirmed before the node is marked
// dead, one probe per node at a time shared with any check already probing
// it. ctx bounds the whole probe, timeout each of its (at most two) attempts;
// see ProbeHedgeDelay for the budget. A probe that found nothing out
// (ctx ended, the network was switching) returns ctx's error or
// ErrProbeDiscarded and records nothing.
func ProbeNode(ctx context.Context, p C.Proxy, url string, expectedStatus utils.IntRanges[uint16], timeout time.Duration) (uint16, error) {
	wasAlive := p.AliveForTestUrl(url)
	// The probe needs only a context and a timeout from its health check.
	outcome, result := (&HealthCheck{ctx: ctx, timeout: timeout}).probe(p, url, expectedStatus)
	if outcome == probePassed && result != nil {
		comparePaths(p, url, expectedStatus, timeout, result.Delay)
	}
	if wasAlive && outcome != probeCancelled && outcome != probeShared && !p.AliveForTestUrl(url) {
		// A caller's round has no summary of its own in the core log.
		log.Warnln("[Проба] %s: перестал отвечать (%s)", p.Name(), probeReason(result))
	}
	switch {
	case outcome == probeCancelled:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return 0, ErrProbeDiscarded
	case result == nil:
		// A node that cannot hold its probe results was recorded directly.
		if p.AliveForTestUrl(url) {
			return p.LastDelayForTestUrl(url), nil
		}
		return 0, errProbeFailed
	case result.OK():
		return result.Delay, nil
	case result.Err != nil:
		return 0, result.Err
	default:
		return 0, fmt.Errorf("%w: %d", errUnexpectedStatus, result.Status)
	}
}

var (
	// ErrProbeDiscarded is a probe whose result says nothing about the node:
	// it ran while the network was switching or the process was paused.
	ErrProbeDiscarded   = errors.New("probe discarded")
	errProbeFailed      = errors.New("probe failed")
	errProbeStuck       = errors.New("probe did not end by its deadline")
	errUnexpectedStatus = errors.New("unexpected status code")
)

func (hc *HealthCheck) close() {
	hc.ctxCancel()
}

func NewHealthCheck(proxies []C.Proxy, url string, timeout uint, interval uint, lazy bool, expectedStatus utils.IntRanges[uint16]) *HealthCheck {
	if url == "" {
		expectedStatus = nil
		interval = 0
	}
	if timeout == 0 {
		timeout = 5000
	}
	// The scheduled rounds read the whole body of a GET probe: traffic cut
	// after the first kilobytes is found by them, not by the probes between.
	ctx, cancel := context.WithCancel(C.WithProbeBody(context.Background()))

	return &HealthCheck{
		ctx:            ctx,
		ctxCancel:      cancel,
		proxies:        proxies,
		changed:        make(chan struct{}, 1),
		url:            url,
		timeout:        time.Duration(timeout) * time.Millisecond,
		extra:          map[string]*extraOption{},
		interval:       time.Duration(interval) * time.Second,
		lazy:           lazy,
		expectedStatus: expectedStatus,
	}
}
