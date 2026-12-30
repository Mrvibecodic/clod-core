package outbound

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/once"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/sing-quic/hysteria2"
)

// hy2AsideLimit is how many connections set aside may carry streams at once.
const hy2AsideLimit = 2

var hy2AsideGrace = 15 * time.Second

var errHy2Moved = errors.New("the node has moved to another connection")

// hy2Conns is the connection of a Hysteria2 node and those set aside: a
// hysteria2.Client keeps one connection and dials again when it has none.
type hy2Conns struct {
	newClient func() (*hysteria2.Client, error)

	mu    sync.Mutex
	conn  *hy2Conn
	aside map[*hy2Conn]struct{}
}

type hy2Conn struct {
	client *hysteria2.Client
	// Under hy2Conns.mu.
	open   int // streams and packet sessions
	closed bool
}

func newHy2Conns(newClient func() (*hysteria2.Client, error)) (*hy2Conns, error) {
	client, err := newClient()
	if err != nil {
		return nil, err
	}
	return &hy2Conns{newClient: newClient, conn: &hy2Conn{client: client}, aside: map[*hy2Conn]struct{}{}}, nil
}

type pinnedHy2Conn struct {
	conns *hy2Conns
	conn  *hy2Conn
}

// take returns the connection for a new stream, and done ends the stream. A
// stream pinned to a connection closed meanwhile gets none: its client would
// dial again.
func (s *hy2Conns) take(ctx context.Context) (client *hysteria2.Client, done func(), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn := s.conn
	if pin, ok := C.PinnedConn(ctx).(pinnedHy2Conn); ok && pin.conns == s {
		if conn = pin.conn; conn.closed {
			return nil, nil, net.ErrClosed
		}
	}
	conn.open++
	return conn.client, once.OnceFunc(func() { s.done(conn) }), nil
}

func (s *hy2Conns) done(conn *hy2Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn.open--
	if conn.closed && conn.open == 0 {
		// The stream may have dialed after the client was closed, and the
		// client opens a new connection then: that one too waits for what
		// the stream has yet to send.
		time.AfterFunc(hy2AsideGrace, func() { _ = conn.client.CloseWithError(errHy2Moved) })
	}
	if _, aside := s.aside[conn]; aside {
		s.closeIdleLocked(conn)
	}
}

// closeIdleLocked closes a connection set aside once it has carried nothing
// for hy2AsideGrace: closing it drops what its last stream has yet to send.
func (s *hy2Conns) closeIdleLocked(conn *hy2Conn) {
	if conn.open > 0 {
		return
	}
	time.AfterFunc(hy2AsideGrace, func() {
		s.mu.Lock()
		_, aside := s.aside[conn]
		last := aside && conn.open == 0
		if last {
			delete(s.aside, conn)
			conn.closed = true
		}
		s.mu.Unlock()
		if last {
			_ = conn.client.CloseWithError(errHy2Moved)
		}
	})
}

// fullLocked reports whether the connections set aside that still carry
// streams are as many as may be.
func (s *hy2Conns) fullLocked() bool {
	busy := 0
	for conn := range s.aside {
		if conn.open > 0 {
			busy++
		}
	}
	return busy >= hy2AsideLimit
}

// replaceLocked puts next in the place of the connection in use, whose
// streams go on over it until they end.
func (s *hy2Conns) replaceLocked(next *hy2Conn) {
	old := s.conn
	s.conn = next
	s.aside[old] = struct{}{}
	s.closeIdleLocked(old)
}

// closeAll closes every connection of the node. The node may go on, over a new
// client: closing one waits for a dial it has in progress, and the next streams
// would wait with it.
func (s *hy2Conns) closeAll(err error) {
	client, clientErr := s.newClient()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aside[s.conn] = struct{}{}
	for conn := range s.aside {
		conn.closed = clientErr == nil || conn != s.conn
		go conn.client.CloseWithError(err)
	}
	s.aside = map[*hy2Conn]struct{}{}
	if clientErr == nil {
		s.conn = &hy2Conn{client: client}
	}
}

type hy2SpareConn struct {
	conns       *hy2Conns
	kept, spare *hy2Conn
}

var _ C.SpareConn = (*hy2SpareConn)(nil)

func (s *hy2Conns) spareConn() C.SpareConn {
	s.mu.Lock()
	kept := s.conn
	ready := kept.open > 0 && !s.fullLocked()
	s.mu.Unlock()
	if !ready {
		return nil
	}
	client, err := s.newClient()
	if err != nil {
		return nil
	}
	return &hy2SpareConn{conns: s, kept: kept, spare: &hy2Conn{client: client}}
}

func (c *hy2SpareConn) Kept(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedHy2Conn{c.conns, c.kept})
}

func (c *hy2SpareConn) Spare(ctx context.Context) context.Context {
	return C.PinConn(ctx, pinnedHy2Conn{c.conns, c.spare})
}

func (c *hy2SpareConn) Take() bool {
	s := c.conns
	s.mu.Lock()
	taken := s.conn == c.kept
	if taken {
		s.replaceLocked(c.spare)
	}
	s.mu.Unlock()
	if !taken {
		c.Drop()
	}
	return taken
}

func (c *hy2SpareConn) Drop() {
	c.conns.mu.Lock()
	c.spare.closed = true
	c.conns.mu.Unlock()
	_ = c.spare.client.CloseWithError(errHy2Moved)
}

type hy2Stream struct {
	net.Conn
	done func()
}

func (c *hy2Stream) Close() error {
	defer c.done()
	return c.Conn.Close()
}

func (c *hy2Stream) Upstream() any           { return c.Conn }
func (c *hy2Stream) ReaderReplaceable() bool { return true }
func (c *hy2Stream) WriterReplaceable() bool { return true }

type hy2PacketConn struct {
	N.EnhancePacketConn
	done func()
}

func (c *hy2PacketConn) Close() error {
	defer c.done()
	return c.EnhancePacketConn.Close()
}

func (c *hy2PacketConn) Upstream() any           { return c.EnhancePacketConn }
func (c *hy2PacketConn) ReaderReplaceable() bool { return true }
func (c *hy2PacketConn) WriterReplaceable() bool { return true }
