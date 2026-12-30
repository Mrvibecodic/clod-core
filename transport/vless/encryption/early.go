package encryption

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
)

// RedialFunc opens another way to the same server, up to where the encryption
// begins.
type RedialFunc func(ctx context.Context) (net.Conn, error)

const (
	earlyDataLimit   = 128 << 10
	earlyVerdictWait = 5 * time.Second
	earlyRepeatLimit = 10 * time.Second
)

var errTicketRefused = errors.New("new handshake needed")

// earlyData is what a connection opened with a ticket has sent before the first
// answer. A server that does not know the ticket has read none of it, so it is
// sent again after a full handshake over another connection.
type earlyData struct {
	redial RedialFunc

	writeMu   sync.Mutex // held while writing, and by the one who replaces the connection
	sent      []byte
	sentClose bool

	mu            sync.Mutex // guards CommonConn.Conn and the fields below
	final         bool       // no repeat: too much is sent, or the writer or the reader got an error
	broken        error      // of the write that failed, what follows is only kept
	closed        bool
	cancel        context.CancelFunc
	readDeadline  time.Time
	writeDeadline time.Time
}

func (c *CommonConn) writeEarly(e *earlyData, b []byte) (int, error) {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if c.early.Load() != e {
		return c.write(b)
	}
	if broken, err := e.keep(b); err != nil {
		return 0, err
	} else if broken {
		return len(b), nil
	}
	n, err := c.write(b)
	if err != nil && c.leaveToReader(e, err) {
		return len(b), nil
	}
	return n, err
}

// keep stores b for a repeat. broken tells that it is not to be written now, and
// err that it will not be sent at all.
func (e *earlyData) keep(b []byte) (broken bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.sent)+len(b) > earlyDataLimit {
		e.final = true
	}
	if e.final {
		e.sent = nil
		return false, e.broken
	}
	e.sent = append(e.sent, b...)
	return e.broken != nil, nil
}

// leaveToReader is for a write that failed: the server closes the connection
// behind its refusal, and a write may notice that before the reader gets to the
// refusal. The reader either has the data sent again or gets an error itself.
// While PreWrite is not out there is nothing to refuse, and the caller may still
// open another connection.
func (c *CommonConn) leaveToReader(e *earlyData, err error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if c.PreWrite != nil || errors.Is(err, os.ErrDeadlineExceeded) {
		e.final = true
	}
	if e.final || c.early.Load() != e {
		return false
	}
	e.broken = err
	time.AfterFunc(earlyVerdictWait, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if c.early.Load() == e && !e.final && e.cancel == nil {
			e.final = true
			_ = c.Conn.Close()
		}
	})
	return true
}

// settleEarly ends the wait for the answer. After a write that failed nothing
// more is written: the server would miss what was only kept.
func (c *CommonConn) settleEarly() {
	e := c.early.Load()
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.broken != nil {
		e.final = true
		return
	}
	c.early.Store(nil)
}

// repeatEarly replaces a connection whose ticket was refused.
func (c *CommonConn) repeatEarly(e *earlyData, client *ClientInstance) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), earlyRepeatLimit)
	defer cancel()

	e.mu.Lock()
	e.cancel = cancel
	if !e.readDeadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, e.readDeadline)
		defer cancel()
	}
	_ = c.Conn.Close() // lets go of a writer
	e.mu.Unlock()

	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	defer c.early.Store(nil)
	e.mu.Lock()
	final := e.final
	e.mu.Unlock()
	if final {
		return errTicketRefused
	}

	fresh, err := client.repeat(ctx, e)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err == nil && e.closed {
		_ = fresh.Conn.Close()
		err = net.ErrClosed
	}
	if err != nil {
		if e.closed {
			return net.ErrClosed
		}
		if !e.readDeadline.IsZero() && !time.Now().Before(e.readDeadline) {
			return os.ErrDeadlineExceeded
		}
		return fmt.Errorf("%w: %w", errTicketRefused, err)
	}
	c.Conn = fresh.Conn
	c.UseAES = fresh.UseAES
	c.UnitedKey = fresh.UnitedKey
	c.PreWrite = nil
	c.AEAD = fresh.AEAD
	c.PeerAEAD = fresh.PeerAEAD
	c.PeerPadding = fresh.PeerPadding
	c.Client = nil
	if !e.readDeadline.IsZero() {
		_ = c.Conn.SetReadDeadline(e.readDeadline)
	}
	if !e.writeDeadline.IsZero() {
		_ = c.Conn.SetWriteDeadline(e.writeDeadline)
	}
	return nil
}

// repeat opens a connection with a full handshake and sends the data over it.
func (i *ClientInstance) repeat(ctx context.Context, e *earlyData) (_ *CommonConn, err error) {
	conn, err := e.redial(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = conn.Close()
		}
	}()
	done := N.SetupContextForConn(ctx, conn)
	defer done(&err)
	fresh, err := i.handshake(conn, false)
	if err != nil {
		return nil, err
	}
	if _, err = fresh.Write(e.sent); err != nil {
		return nil, err
	}
	if e.sentClose {
		if err = fresh.CloseWrite(); err != nil {
			return nil, err
		}
	}
	return fresh, nil
}

// RawConn returns the connection under the encryption.
func (c *CommonConn) RawConn() net.Conn {
	if e := c.early.Load(); e != nil {
		e.mu.Lock()
		defer e.mu.Unlock()
	}
	return c.Conn
}

func (c *CommonConn) LocalAddr() net.Addr { return c.RawConn().LocalAddr() }

func (c *CommonConn) RemoteAddr() net.Addr { return c.RawConn().RemoteAddr() }

func (c *CommonConn) Close() error {
	if e := c.early.Load(); e != nil {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.closed, e.final = true, true
		if e.cancel != nil {
			e.cancel()
		}
	}
	return c.Conn.Close()
}

func (c *CommonConn) CloseWrite() error {
	e := c.early.Load()
	if e == nil {
		return N.CloseWrite(c.Conn)
	}
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if c.early.Load() != e {
		return N.CloseWrite(c.Conn)
	}
	e.sentClose = true
	if e.broken != nil {
		return nil
	}
	err := N.CloseWrite(c.Conn)
	if err != nil && c.leaveToReader(e, err) {
		return nil
	}
	return err
}

func (c *CommonConn) SetDeadline(t time.Time) error { return c.setDeadline(t, true, true) }

func (c *CommonConn) SetReadDeadline(t time.Time) error { return c.setDeadline(t, true, false) }

func (c *CommonConn) SetWriteDeadline(t time.Time) error { return c.setDeadline(t, false, true) }

func (c *CommonConn) setDeadline(t time.Time, read, write bool) error {
	if e := c.early.Load(); e != nil {
		e.mu.Lock()
		defer e.mu.Unlock()
		if read {
			e.readDeadline = t
		}
		if write {
			e.writeDeadline = t
		}
	}
	switch {
	case read && write:
		return c.Conn.SetDeadline(t)
	case read:
		return c.Conn.SetReadDeadline(t)
	default:
		return c.Conn.SetWriteDeadline(t)
	}
}
