package xhttp

import "time"

// Retire has the client's next sessions open over new connections and reports
// whether there were connections to set aside. Those are left alone: their
// sessions go on for as long as they like, and each connection closes when
// its last session ends. See aside.Set.Full for when none is set aside; those
// without a session do not count. The upload and download connections count
// together and are set aside together or not at all. A client without a pool
// keeps none.
func (c *Client) Retire() bool {
	defer c.lockPools()()
	open, busy := 0, 0
	for _, m := range c.pools() {
		for _, entry := range m.entries {
			if entry.isClosed() {
				continue
			}
			open++
			if entry.openUsage.Load() > 0 {
				busy++
			}
		}
	}
	if open == 0 || c.aside.Full(busy) {
		return false
	}
	c.setPoolsAsideLocked(true)
	return true
}

// Move has the next sessions open over new connections, the device having left
// the way the ones of now go. Those work and their sessions go on.
func (c *Client) Move() {
	defer c.lockPools()()
	c.setPoolsAsideLocked(false)
}

func (c *Client) pools() (pools []*ReuseManager) {
	for _, m := range []*ReuseManager{c.uploadManager, c.downloadManager} {
		if m != nil {
			pools = append(pools, m)
		}
	}
	return pools
}

func (c *Client) lockPools() (unlock func()) {
	pools := c.pools()
	for _, m := range pools {
		m.mu.Lock()
	}
	return func() {
		for _, m := range pools {
			m.mu.Unlock()
		}
	}
}

func (c *Client) setPoolsAsideLocked(stuck bool) {
	for _, m := range c.pools() {
		c.aside.Add(stuck, c.closeWhenIdle, m.entries...)
		m.entries = nil
	}
}

func (c *Client) closeWhenIdle(entry *reuseEntry, step, grace time.Duration) {
	tick := time.NewTicker(step)
	defer tick.Stop()
	for busyAt := time.Now(); !entry.isClosed(); {
		if entry.openUsage.Load() > 0 {
			busyAt = time.Now()
		} else if time.Since(busyAt) >= grace {
			break
		}
		select {
		case <-tick.C:
		case <-c.ctx.Done():
			entry.close()
		}
	}
	entry.close()
}

// CloseRetired closes the connections the client has set aside, whatever
// sessions they still carry. Closing the client does it as well; this is for
// when the client goes on.
func (c *Client) CloseRetired() {
	c.aside.Close((*reuseEntry).close)
}

// Pooled reports whether the client keeps a pool of connections for its
// sessions.
func (c *Client) Pooled() bool {
	return c.uploadManager != nil || c.downloadManager != nil
}
