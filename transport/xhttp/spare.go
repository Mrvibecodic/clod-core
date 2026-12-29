package xhttp

import (
	"context"
	"net"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/http"
)

type spareConn struct {
	client      *Client
	kept, spare *reuseEntry
}

var _ C.SpareConn = (*spareConn)(nil)

type pinnedEntry struct {
	client *Client
	entry  *reuseEntry
}

// pinned returns the connection ctx is pinned to, nil if to none. One closed
// meanwhile is an error: over its transport a new one would open that nobody
// closes.
func (c *Client) pinned(ctx context.Context) (http.RoundTripper, error) {
	pin, ok := C.PinnedConn(ctx).(pinnedEntry)
	if !ok || pin.client != c {
		return nil, nil
	}
	transport := pin.entry.take()
	if pin.entry.isClosed() {
		_ = transport.Close()
		return nil, net.ErrClosed
	}
	return transport, nil
}

// SpareConn opens a new connection beside one that carries sessions and takes
// more of them, another one of the pool each time. It returns nil when there
// is none, when retireLimit replaced ones still carry theirs, and for a client
// without a pool or with one of its own for downloads.
func (c *Client) SpareConn() C.SpareConn {
	m := c.uploadManager
	if m == nil || c.makeDownloadTransport != nil {
		return nil
	}
	retiredMu.Lock()
	defer retiredMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if asideLocked(c, false) >= retireLimit {
		return nil
	}
	now := time.Now()
	for i, entry := range m.entries {
		if entry.openUsage.Load() > 0 && entry.takesMore(now) {
			m.entries = append(append(append([]*reuseEntry(nil), m.entries[:i]...), m.entries[i+1:]...), entry)
			return &spareConn{client: c, kept: entry, spare: m.newEntry(m.maker(), now)}
		}
	}
	return nil
}

func (s *spareConn) Kept(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedEntry{s.client, s.kept})
}

func (s *spareConn) Spare(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedEntry{s.client, s.spare})
}

func (s *spareConn) Take() bool {
	if s.replace() {
		return true
	}
	s.Drop()
	return false
}

func (s *spareConn) replace() bool {
	m := s.client.uploadManager
	retiredMu.Lock()
	defer retiredMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.spare.isClosed() {
		return false
	}
	for i, entry := range m.entries {
		if entry != s.kept || entry.isClosed() {
			continue
		}
		m.entries[i] = s.spare
		setAsideLocked(s.client, false, s.client.ctx.Done(), []*reuseEntry{s.kept})
		return true
	}
	return false
}

func (s *spareConn) Drop() {
	s.spare.close()
}
