package adapter

import (
	"sync"
	"time"

	rand "github.com/metacubex/randv2"
)

const (
	// pathCheckFirst is how long after its first probe a node may have its
	// connection compared with a new one, pathCheckWait how long after a
	// comparison: each doubles the wait, up to pathCheckMax. A probe much
	// slower than the last comparison left the node cuts it to pathCheckWait.
	pathCheckFirst = 3 * time.Minute
	pathCheckWait  = 15 * time.Minute
	pathCheckMax   = time.Hour

	// pathSlower is how many milliseconds, on top of half as much again, make
	// a probe much slower.
	pathSlower = 40
)

// PathCheck decides when the connection a node keeps for its streams is worth
// comparing with a new one: a connection stays on the way to the server it
// was opened over, however slow that way is or becomes.
type PathCheck struct {
	mu      sync.Mutex
	running bool
	next    time.Time
	soonest time.Time
	wait    time.Duration
	url     string // of the last comparison
	delay   uint16 // it left the node with
}

// Due reports whether to compare now, delay being what a probe of url over the
// connection in use has just measured. Every Due that says so is followed by
// one call of End.
func (c *PathCheck) Due(url string, delay uint16, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.next.IsZero() {
		c.next = now.Add(aboutAs(pathCheckFirst))
	}
	slower := c.delay > 0 && url == c.url && int(delay) >= int(c.delay)+pathSlower && int(delay)*2 >= int(c.delay)*3
	if c.running || now.Before(c.next) && (!slower || now.Before(c.soonest)) {
		return false
	}
	c.running = true
	return true
}

// End takes the outcome of a comparison, delay being what the node answers url
// in now, 0 if that is not known. compared is false when there was no
// connection to compare.
func (c *PathCheck) End(url string, compared bool, delay uint16, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
	if !compared {
		return
	}
	switch {
	case c.wait == 0:
		c.wait = pathCheckWait
	case c.wait < pathCheckMax:
		c.wait *= 2
	}
	c.url, c.delay = url, delay
	c.next = now.Add(aboutAs(c.wait))
	c.soonest = now.Add(aboutAs(pathCheckWait))
}

func aboutAs(d time.Duration) time.Duration {
	return d*3/4 + rand.N(d/2)
}

// Probing reports whether a probe of the node is running, with a stream of its
// own on the connection the node keeps.
func (p *Proxy) Probing() bool {
	return p.probing.Load() > 0
}

func (p *Proxy) PathCheck() *PathCheck {
	return &p.pathCheck
}
