package gun

import "time"

// Retire has the next streams open over new connections and reports whether
// there were connections to set aside. Those are left alone: their streams go
// on for as long as they like, and each connection closes when its last
// stream ends. A connection that stalled is not asked again, one that only
// lagged loses nothing. See aside.Set.Full for when none is set aside; those
// without a stream do not count.
func (c *Client) Retire() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	busy := 0
	for _, t := range c.transports {
		if t.count.Load() > 0 {
			busy++
		}
	}
	if len(c.transports) == 0 || c.aside.Full(busy) {
		return false
	}
	c.aside.Add(true, (*Transport).closeAfterIdle, c.transports...)
	c.transports = nil
	return true
}

// leave sets aside only stuck, and only if new streams still open over it.
func (c *Client) leave(stuck *Transport) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	busy := 0
	if stuck.count.Load() > 0 {
		busy = 1
	}
	for i, t := range c.transports {
		if t == stuck && !c.aside.Full(busy) {
			c.transports = append(append([]*Transport(nil), c.transports[:i]...), c.transports[i+1:]...)
			c.aside.Add(true, (*Transport).closeAfterIdle, stuck)
			return
		}
	}
}

// Move has the next streams open over new connections, the device having left
// the way the ones of now go. Those work and their streams go on.
func (c *Client) Move() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.aside.Add(false, (*Transport).closeAfterIdle, c.transports...)
	c.transports = nil
}

// CloseRetired closes the connections the client has set aside, whatever
// streams they still carry. They are no longer the client's to hand out, so
// closing the client alone would leave them open.
func (c *Client) CloseRetired() {
	c.aside.Close(func(t *Transport) { _ = t.Close() })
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
