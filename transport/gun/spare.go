package gun

import (
	"context"

	"github.com/metacubex/mihomo/component/aside"
	C "github.com/metacubex/mihomo/constant"
)

type spareConn struct {
	client      *Client
	kept, spare *Transport
}

var _ C.SpareConn = (*spareConn)(nil)

type pinnedTransport struct {
	client    *Client
	transport *Transport
}

func (c *Client) pinned(ctx context.Context) *Transport {
	if pin, ok := C.PinnedConn(ctx).(pinnedTransport); ok && pin.client == c {
		return pin.transport
	}
	return nil
}

// SpareConn opens a new connection beside one that carries streams, another
// one of the pool each time. It returns nil when none does, or when
// aside.Limit replaced ones still carry theirs.
func (c *Client) SpareConn() C.SpareConn {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.aside.Len(false) >= aside.Limit {
		return nil
	}
	for i, t := range c.transports {
		if t.count.Load() > 0 {
			c.transports = append(append(append([]*Transport(nil), c.transports[:i]...), c.transports[i+1:]...), t)
			return &spareConn{client: c, kept: t, spare: c.maker()}
		}
	}
	return nil
}

func (s *spareConn) Kept(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedTransport{s.client, s.kept})
}

func (s *spareConn) Spare(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedTransport{s.client, s.spare})
}

func (s *spareConn) Take() bool {
	c := s.client
	c.mutex.Lock()
	for i, t := range c.transports {
		if t == s.kept {
			c.transports[i] = s.spare
			c.aside.Add(false, (*Transport).closeAfterIdle, t)
			c.mutex.Unlock()
			return true
		}
	}
	c.mutex.Unlock()
	s.Drop()
	return false
}

func (s *spareConn) Drop() {
	_ = s.spare.Close()
}
