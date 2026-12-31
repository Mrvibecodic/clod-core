package encryption

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// echoServer answers over the encryption with what it got; forget has it lose
// its tickets, as a restart does.
type echoServer struct {
	net.Listener
	t        *testing.T
	config   string
	instance atomic.Pointer[ServerInstance]
	refused  atomic.Int32
}

func (s *echoServer) forget() {
	instance, err := NewServer(s.config)
	require.NoError(s.t, err)
	if old := s.instance.Swap(instance); old != nil {
		_ = old.Close()
	}
}

func newEchoServer(t *testing.T, mode string) (*echoServer, *ClientInstance) {
	private, public, _, err := GenX25519("")
	require.NoError(t, err)
	client, err := NewClient("mlkem768x25519plus." + mode + ".0rtt." + public)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &echoServer{Listener: listener, t: t, config: "mlkem768x25519plus." + mode + ".600s." + private}
	s.forget()
	t.Cleanup(func() { _ = listener.Close(); _ = s.instance.Load().Close() })
	go func() {
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer raw.Close()
				conn, err := s.instance.Load().Handshake(raw, nil)
				if err != nil {
					s.refused.Add(1)
					return
				}
				_, _ = io.Copy(conn, conn)
				_ = conn.CloseWrite()
			}()
		}
	}()
	return s, client
}

func (s *echoServer) dial(context.Context) (net.Conn, error) {
	return net.Dial("tcp", s.Addr().String())
}

func (s *echoServer) open(client *ClientInstance, redial RedialFunc) *CommonConn {
	raw, err := s.dial(nil)
	require.NoError(s.t, err)
	conn, err := client.HandshakeWithRedial(raw, redial)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	return conn
}

func noRedial(t *testing.T) RedialFunc {
	return func(context.Context) (net.Conn, error) {
		t.Error("a second connection is opened")
		return nil, errors.New("not expected")
	}
}

// exchange writes size bytes in pieces and reads them back at the same time.
func exchange(conn net.Conn, size, piece int, halfClose bool) error {
	data := make([]byte, size)
	_, _ = rand.Read(data)
	written := make(chan error, 1)
	go func() {
		var err error
		for rest := data; len(rest) > 0 && err == nil; {
			n := piece
			if n > len(rest) {
				n = len(rest)
			}
			var m int
			if m, err = conn.Write(rest[:n]); err == nil && m != n {
				err = io.ErrShortWrite
			}
			rest = rest[n:]
		}
		if err == nil && halfClose {
			err = conn.(*CommonConn).CloseWrite()
		}
		written <- err
	}()
	got := make([]byte, size)
	if _, err := io.ReadFull(conn, got); err != nil {
		return err
	}
	if !bytes.Equal(got, data) {
		return errors.New("the data has changed")
	}
	return <-written
}

func TestForgottenTicketLosesNothing(t *testing.T) {
	for _, mode := range []string{"native", "xorpub", "random"} {
		t.Run(mode, func(t *testing.T) {
			s, client := newEchoServer(t, mode)
			require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false))
			require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false), "a ticket the server knows")

			for _, size := range []struct{ all, piece int }{{500, 500}, {100_000, 100_000}, {60_000, 700}, {120_000, 9000}} {
				for _, halfClose := range []bool{false, true} {
					require.NoError(t, exchange(s.open(client, noRedial(t)), 100, 100, false))
					s.forget()
					before := s.refused.Load()
					require.NoError(t, exchange(s.open(client, s.dial), size.all, size.piece, halfClose), "%+v", size)
					require.Eventually(t, func() bool { return s.refused.Load() == before+1 }, 5*time.Second, time.Millisecond)
				}
			}
			require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false), "the ticket of the repeat")
		})
	}
}

func TestForgottenTicketOfManyAtOnce(t *testing.T) {
	s, client := newEchoServer(t, "native")
	require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false))
	s.forget()
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		conn := s.open(client, s.dial)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := exchange(conn, 30_000, 1000, false); err != nil {
				t.Error(err)
			}
			// Settled: the limit of what is kept no longer matters.
			if err := exchange(conn, 1<<20, 32<<10, false); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

// What is beyond the limit is not kept, and the request fails as it did.
func TestForgottenTicketBeyondTheLimit(t *testing.T) {
	s, client := newEchoServer(t, "native")
	require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false))
	s.forget()
	conn := s.open(client, noRedial(t))
	_, _ = conn.Write(make([]byte, earlyDataLimit+1))
	_, err := conn.Read(make([]byte, 10))
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
}

// brokenConn loses its way out: a write fails, reading goes on.
type brokenConn struct {
	net.Conn
	broken atomic.Bool
}

func (c *brokenConn) Write(b []byte) (int, error) {
	if c.broken.Load() {
		return 0, errors.New("broken")
	}
	return c.Conn.Write(b)
}

func TestWriterDoesNotWaitForTheAnswer(t *testing.T) {
	open := func(t *testing.T, forget bool) (*CommonConn, *brokenConn) {
		s, client := newEchoServer(t, "native")
		require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false))
		if forget {
			s.forget()
		}
		raw, err := s.dial(nil)
		require.NoError(t, err)
		way := &brokenConn{Conn: raw}
		conn, err := client.HandshakeWithRedial(way, s.dial)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn, way
	}
	start := time.Now()
	t.Run("after Close", func(t *testing.T) {
		conn, _ := open(t, false)
		require.NoError(t, conn.Close())
		_, err := conn.Write([]byte("x"))
		require.ErrorIs(t, err, net.ErrClosed)
	})
	t.Run("first write", func(t *testing.T) {
		conn, way := open(t, false)
		way.broken.Store(true)
		_, err := conn.Write([]byte("x"))
		require.Error(t, err, "the caller may still open another connection")
	})
	t.Run("deadline", func(t *testing.T) {
		conn, _ := open(t, false)
		require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))
		_, err := conn.Write([]byte("x"))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	})
	t.Run("several writes before a read", func(t *testing.T) {
		conn, way := open(t, true)
		_, err := conn.Write([]byte("one "))
		require.NoError(t, err)
		way.broken.Store(true)
		for _, word := range []string{"two ", "three"} {
			_, err = conn.Write([]byte(word))
			require.NoError(t, err)
		}
		got := make([]byte, 13)
		_, err = io.ReadFull(conn, got)
		require.NoError(t, err)
		require.Equal(t, "one two three", string(got))
		require.NoError(t, exchange(conn, 1000, 1000, false))
	})
	t.Run("the server took the first write only", func(t *testing.T) {
		conn, way := open(t, false)
		_, err := conn.Write([]byte("one"))
		require.NoError(t, err)
		way.broken.Store(true)
		_, _ = conn.Write([]byte("two"))
		_, err = io.ReadFull(conn, make([]byte, 3))
		require.NoError(t, err)
		way.broken.Store(false)
		_, err = conn.Write([]byte("three"))
		require.Error(t, err, "the server would miss the second word")
	})
	require.Less(t, time.Since(start), 3*time.Second)
}

func TestReaderLeavesARepeat(t *testing.T) {
	for name, tc := range map[string]struct {
		wait  time.Duration
		leave func(*CommonConn)
		want  error
	}{
		"Close":         {20 * time.Second, func(c *CommonConn) { _ = c.Close() }, net.ErrClosed},
		"read deadline": {200 * time.Millisecond, func(*CommonConn) {}, os.ErrDeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			s, client := newEchoServer(t, "native")
			require.NoError(t, exchange(s.open(client, noRedial(t)), 1000, 1000, false))
			s.forget()
			dialing := make(chan struct{})
			conn := s.open(client, func(ctx context.Context) (net.Conn, error) {
				close(dialing)
				<-ctx.Done()
				return nil, ctx.Err()
			})
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(tc.wait)))
			_, err := conn.Write([]byte("hello"))
			require.NoError(t, err)
			leave := tc.leave
			go func() {
				<-dialing
				leave(conn)
			}()
			start := time.Now()
			_, err = conn.Read(make([]byte, 10))
			require.ErrorIs(t, err, tc.want)
			require.Less(t, time.Since(start), 3*time.Second)
			_, err = conn.Write([]byte("more"))
			require.Error(t, err)
		})
	}
}
