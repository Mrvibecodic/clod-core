package outboundgroup

import (
	"context"
	"time"

	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// recheckPauses are the waits before the probes of a node the group left: a
// check out of schedule found it dead, the scheduled one may be minutes
// away, and until the node is probed again the group stays where it went.
// One probe after each wait, until the node answers.
var recheckPauses = []time.Duration{15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute}

// recheckFresh is how old a probe of the node by someone else may be for the
// series to take its answer instead of probing the node itself.
const recheckFresh = 10 * time.Second

// series is a run of probes of a node the group left.
type series struct {
	node C.Proxy
	// probation: the node answers again and its control probes run. The
	// group does not go to it for its speed, which its clean records would
	// have it do long before the last one.
	probation bool
}

// leftDead has p, a node the group left because it was found dead, probed
// again ahead of the scheduled check. Only the last node left is probed. A
// series that already follows p goes on as it is: a check that found p dead
// and the group that left it then both tell of the one leave.
func (gb *GroupBase) leftDead(p C.Proxy, d doubt) {
	gb.noteLeave(p)
	gb.recheckMux.Lock()
	following := gb.series != nil && sameNode(gb.series.node, p)
	gb.recheckMux.Unlock()
	if !following {
		gb.recheck(p, d, recheckPauses, recheckControlPauses)
	}
}

// recheckControlPauses are the waits before the control probes a url-test
// group makes of a node the series found alive again, one probe after each:
// at 15, 30, 45 and 60 s. A node that is back for less than a minute is not
// gone back to, and neither is one that goes down for longer than a pause
// within that minute.
var recheckControlPauses = []time.Duration{15 * time.Second, 15 * time.Second, 15 * time.Second, 15 * time.Second}

// recheckReturnGuard is how long after a url-test group went back to a node
// through its control probes a new leave of that node counts as the node
// failing the return, and how long from that leave its revival takes no
// control probes: the group goes back to it only as its scheduled checks
// rank it. A node that flaps slower than the control probes reach would
// have the group come and go with it otherwise.
var recheckReturnGuard = 10 * time.Minute

// recheckRestarts is how many times in a row the series of one node starts
// over after a control probe it failed. A node that keeps coming and going
// is left to the scheduled checks after that: the series would follow it for
// as long as it flaps.
const recheckRestarts = 3

// recheck probes p after each of the pauses. The series ends when p is
// alive, when a newer series of the group has taken its place, or when p is
// no longer one of the group's nodes. A probe of p by someone else does not
// end it: the scheduled check and the checks of the group probe p as one of
// many and do not follow it up. A probe of theirs that is fresh at a turn is
// taken for the turn's own.
//
// A group other than url-test takes p back as soon as it is alive. A url-test
// group ranks a node by its last few probes, and the failures among them keep
// it off a node that is back for minutes: control probes, after each of the
// controls waits, that p all passes leave it none, and the group makes its
// choice anew. One that fails starts the series over, recheckRestarts times
// at most. A node with a failure still among the records it is ranked by, a
// try a control probe needed included, is left to the scheduled checks. So is
// one the group went back to this way and left dead again soon after, for
// recheckReturnGuard from that leave.
func (gb *GroupBase) recheck(p C.Proxy, d doubt, pauses, controls []time.Duration) {
	if p.AliveForTestUrl(d.url) {
		return
	}
	s := &series{node: p}
	gb.recheckMux.Lock()
	gb.series = s
	gb.recheckMux.Unlock()
	go func() {
		back := gb.follow(s, d, pauses, controls)
		gb.recheckMux.Lock()
		if gb.series == s {
			gb.series = nil
		}
		gb.recheckMux.Unlock()
		if back && d.again != nil {
			d.again()
		}
	}()
}

// follow runs the series and reports whether the group takes the node back.
func (gb *GroupBase) follow(s *series, d doubt, pauses, controls []time.Duration) bool {
	for restarts := 0; ; restarts++ {
		if !gb.probeUntil(true, s, d, pauses) {
			return false
		}
		log.Infoln("[Проба] %s снова отвечает", s.node.Name())
		if gb.Type() != C.URLTest {
			return true
		}
		gb.recheckMux.Lock()
		s.probation = !sameNode(gb.returned, s.node) || !time.Now().Before(gb.returnGuardUntil)
		guarded := !s.probation
		gb.recheckMux.Unlock()
		if guarded {
			log.Infoln("[Проба] %s: недавно возвращался и упал — возврат теперь только по плановым проверкам", s.node.Name())
			return false
		}
		failed := gb.probeUntil(false, s, d, controls)
		gb.recheckMux.Lock()
		s.probation = false
		gb.recheckMux.Unlock()
		if !gb.following(s) {
			return false
		}
		if !failed {
			if !cleanWindow(s.node, d.url) {
				return false
			}
			gb.recheckMux.Lock()
			gb.returned, gb.returnedAt, gb.returnGuardUntil = s.node, time.Now(), time.Time{}
			gb.recheckMux.Unlock()
			log.Infoln("[Проба] %s: контрольные пробы прошли, узел снова в выборе", s.node.Name())
			return true
		}
		if restarts == recheckRestarts {
			log.Infoln("[Проба] %s: то отвечает, то нет — дальше его проверяет только плановая проверка", s.node.Name())
			return false
		}
	}
}

// probeUntil probes the node of s after each of the pauses until it is alive,
// or dead, as asked, and reports whether it came to that.
func (gb *GroupBase) probeUntil(alive bool, s *series, d doubt, pauses []time.Duration) bool {
	seen := lastProbe(s.node, d.url)
	for _, pause := range pauses {
		time.Sleep(pause)
		if !gb.following(s) {
			return false
		}
		if seen = gb.recheckTurn(s.node, d, seen); s.node.AliveForTestUrl(d.url) == alive {
			return true
		}
	}
	return false
}

// following reports whether s is still the group's latest series and its node
// still one of the group's. The series goes on over the object that has
// replaced the node.
func (gb *GroupBase) following(s *series) bool {
	gb.recheckMux.Lock()
	defer gb.recheckMux.Unlock()
	if gb.series != s {
		return false
	}
	node := heirOf(s.node, gb.GetProxies(false))
	if node != nil {
		s.node = node
	}
	return node != nil
}

// probeBudget is how long a check of the group gives a probe of ProbeNode at
// timeout: its first try may wait up to ProbeReserve for its turn to the
// host, and a second try started after that still has a whole timeout of its
// own before the end of the probe, which takes ProbeReserve more.
func probeBudget(timeout time.Duration) time.Duration {
	return provider.ProbeHedgeDelay + timeout + 2*C.ProbeReserve
}

// recheckTurn probes p unless someone else has, since seen, and recently
// enough for the series to take their answer. It returns when p was last
// probed.
func (gb *GroupBase) recheckTurn(p C.Proxy, d doubt, seen time.Time) time.Time {
	if last := lastProbe(p, d.url); last.Equal(seen) || time.Since(last) >= recheckFresh {
		timeout := time.Duration(gb.testTimeout) * time.Millisecond
		expected, _ := utils.NewUnsignedRanges[uint16](d.expected)
		ctx, cancel := context.WithTimeout(context.Background(), probeBudget(timeout))
		_, _ = provider.ProbeNode(ctx, p, d.url, expected, timeout)
		cancel()
	}
	return lastProbe(p, d.url)
}

// noteLeave notes that the group leaves p dead. A leave of the node the group
// went back to through control probes, within recheckReturnGuard of that
// return, starts the guard: see recheck.
func (gb *GroupBase) noteLeave(p C.Proxy) {
	gb.recheckMux.Lock()
	defer gb.recheckMux.Unlock()
	if now := time.Now(); sameNode(gb.returned, p) && now.Sub(gb.returnedAt) < recheckReturnGuard && !now.Before(gb.returnGuardUntil) {
		gb.returnGuardUntil = now.Add(recheckReturnGuard)
	}
}

// cleanWindow reports whether the records p is ranked by, the last
// flakyWindow, are all answers: no failure among them, a try a probe needed
// before it answered included.
func cleanWindow(p C.Proxy, url string) bool {
	history := probeHistory(p, url)
	if len(history) < flakyWindow {
		return false
	}
	for _, record := range history[len(history)-flakyWindow:] {
		if record.Delay == 0 {
			return false
		}
	}
	return true
}

// onProbation is the node the group's series is making control probes of, nil
// if none.
func (gb *GroupBase) onProbation() C.Proxy {
	gb.recheckMux.Lock()
	defer gb.recheckMux.Unlock()
	if gb.series == nil || !gb.series.probation {
		return nil
	}
	return gb.series.node
}

// sameNode reports whether p and q are one node: a provider update replaces
// the objects of its nodes. A namesake from another provider is another server.
func sameNode(p, q C.Proxy) bool {
	return p == q || p != nil && q != nil && p.Name() == q.Name() && p.ProxyInfo().ProviderName == q.ProxyInfo().ProviderName
}

// heirOf is the object p goes by in the list, nil if it is not there.
func heirOf(p C.Proxy, proxies []C.Proxy) (heir C.Proxy) {
	for _, proxy := range proxies {
		if proxy == p {
			return p
		}
		if heir == nil && sameNode(proxy, p) {
			heir = proxy
		}
	}
	return heir
}

// The pause between the checks of the whole group that failed connections
// through a dead node ask for while no node of the group is alive.
const (
	failedDeadPauseFirst = 5 * time.Second
	failedDeadPauseMax   = time.Minute
)

// failedDead answers the connections through p, a node marked dead, that
// failed. With another node alive the group has left p, or leaves it at its
// next connection: these are connections that were being opened through p
// when it was found dead, and they ask nothing. With no node alive there is
// nobody else to go to, and the whole group is checked to find the nodes
// that are back, though no more often than the pause allows: without a
// network every connection fails, and back-to-back checks would find nothing
// new. The pause doubles with every such check, up to failedDeadPauseMax,
// and starts anew once a connection through the group gets an answer or a
// node is alive again.
func (gb *GroupBase) failedDead(p C.Proxy, d doubt) {
	if len(d.next(p)) > 0 {
		gb.failedDeadOver()
		return
	}
	gb.failedDeadMux.Lock()
	now := time.Now()
	if now.Before(gb.failedDeadNext) {
		gb.failedDeadMux.Unlock()
		return
	}
	if gb.failedDeadPause == 0 {
		gb.failedDeadPause = failedDeadPauseFirst
	}
	gb.failedDeadNext = now.Add(gb.failedDeadPause)
	if gb.failedDeadPause *= 2; gb.failedDeadPause > failedDeadPauseMax {
		gb.failedDeadPause = failedDeadPauseMax
	}
	gb.failedDeadMux.Unlock()
	d.all()
	if len(d.next(nil)) > 0 {
		gb.failedDeadOver()
	}
}

// failedDeadOver ends the pause of failedDead: the group has a node that
// answers.
func (gb *GroupBase) failedDeadOver() {
	gb.failedDeadMux.Lock()
	gb.failedDeadNext, gb.failedDeadPause = time.Time{}, 0
	gb.failedDeadMux.Unlock()
}
