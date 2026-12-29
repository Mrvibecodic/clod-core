package gun

import (
	"sync"
	"time"
)

// retireLimit is how many connections set aside a client keeps open at most.
// A node slow under load would have one set aside on every check, and long
// streams keep each of them open: past the limit nothing more is set aside.
const retireLimit = 2

// asideGrace is how long a connection that works stays open after its last
// stream: closing it drops what that stream has yet to send.
var asideGrace = 15 * time.Second

// retireStep is how often a connection set aside is looked at.
var retireStep = time.Second

var (
	retiredMu sync.Mutex
	// retired holds the connections each client has set aside and not yet
	// closed: their number is what counts toward retireLimit. A client is
	// dropped from it at zero, so it does not keep the client alive. The value
	// is true for those of Retire, which alone count toward its limit: it must
	// not refuse to leave a stuck connection because of ones that work.
	retired = map[*Client]map[*Transport]bool{}
)

// Retire has the next streams open over new connections and reports whether
// there were connections to set aside. Those are left alone: their streams go
// on for as long as they like, and each connection closes when its last
// stream ends. A connection that stalled is not asked again, one that only
// lagged loses nothing. With nothing set aside and still open, the current
// connections are always set aside, however many they are: a pool as large as
// the server asks for is set aside whole once. Past that, nothing more is set
// aside and the streams go on as they did while the connections set aside and
// still open, with the current ones that carry streams, would go past
// retireLimit. Those without a stream do not count: they are set aside with
// the rest and close at once.
func (c *Client) Retire() bool {
	retiredMu.Lock()
	c.mutex.Lock()
	old := c.transports
	busy := 0
	for _, t := range old {
		if t.count.Load() > 0 {
			busy++
		}
	}
	if n := asideLocked(c, true); len(old) == 0 || (n > 0 && n+busy > retireLimit) {
		c.mutex.Unlock()
		retiredMu.Unlock()
		return false
	}
	c.transports = nil
	c.mutex.Unlock()
	c.setAsideLocked(true, old...)
	retiredMu.Unlock()
	return true
}

// Move has the next streams open over new connections, the device having left
// the way the ones of now go. Those work and their streams go on.
func (c *Client) Move() {
	retiredMu.Lock()
	defer retiredMu.Unlock()
	c.mutex.Lock()
	old := c.transports
	c.transports = nil
	c.mutex.Unlock()
	if len(old) > 0 {
		c.setAsideLocked(false, old...)
	}
}

func asideLocked(c *Client, stuck bool) (n int) {
	for _, each := range retired[c] {
		if each == stuck {
			n++
		}
	}
	return n
}

// setAsideLocked counts the connections, no longer in the pool, as set aside
// and has each closed when its last stream ends. retiredMu is held.
func (c *Client) setAsideLocked(stuck bool, old ...*Transport) {
	set := retired[c]
	if set == nil {
		set = map[*Transport]bool{}
		retired[c] = set
	}
	for _, t := range old {
		set[t] = stuck
	}
	step, grace := retireStep, time.Duration(0)
	if !stuck {
		grace = asideGrace
	}
	for _, t := range old {
		go func(t *Transport) {
			t.closeAfterIdle(step, grace)
			retiredMu.Lock()
			// Gone already when CloseRetired closed it.
			if set := retired[c]; set != nil {
				delete(set, t)
				if len(set) == 0 {
					delete(retired, c)
				}
			}
			retiredMu.Unlock()
		}(t)
	}
}

// CloseRetired closes the connections the client has set aside, whatever
// streams they still carry, and leaves none counted. They are no longer the
// client's to hand out, so closing the client alone would leave them open.
func (c *Client) CloseRetired() {
	retiredMu.Lock()
	set := retired[c]
	delete(retired, c)
	retiredMu.Unlock()
	for t := range set {
		_ = t.Close()
	}
}

// closeAfterIdle looks at the streams once a step and closes the connection
// that had none twice in a row and for grace: a stream that had taken the
// connection and was yet to open on it is counted by then.
func (t *Transport) closeAfterIdle(step, grace time.Duration) {
	tick := time.NewTicker(step)
	defer tick.Stop()
	for idle := 0; idle < 2 || time.Duration(idle)*step < grace; {
		select {
		case <-tick.C:
		case <-t.ctx.Done():
			return
		}
		if t.count.Load() > 0 {
			idle = 0
		} else {
			idle++
		}
	}
	_ = t.Close()
}
