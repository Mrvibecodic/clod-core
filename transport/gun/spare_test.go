package gun

import (
	"context"
	"io"
	"net"
	stdhttp "net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/aside"
	C "github.com/metacubex/mihomo/constant"
)

type spareStand struct {
	client  *Client
	conns   dialedConns
	streams atomic.Int32
}

func newSpareStand(t *testing.T) *spareStand {
	t.Helper()
	step, grace := aside.Step, aside.Grace
	aside.Step, aside.Grace = 20*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { aside.Step, aside.Grace = step, grace })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &spareStand{}
	srv := &stdhttp.Server{Handler: stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		s.streams.Add(1)
		w.WriteHeader(200)
		w.(stdhttp.Flusher).Flush()
		_, _ = io.Copy(io.Discard, r.Body)
	})}
	srv.Protocols = new(stdhttp.Protocols)
	srv.Protocols.SetUnencryptedHTTP2(true)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	s.client = NewClient(func() *Transport {
		return NewTransport(func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
			if err != nil {
				return nil, err
			}
			w := &watchedConn{Conn: c}
			s.conns.add(w)
			return w, nil
		}, nil, &Config{Host: "example.com"})
	}, 0, 0, 0)
	t.Cleanup(func() { s.client.Close() })
	return s
}

// open opens a stream and waits until the server has it.
func (s *spareStand) open(t *testing.T, ctx context.Context) net.Conn {
	t.Helper()
	before := s.streams.Load()
	conn, err := s.client.DialContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the stream did not reach the server", func() bool { return s.streams.Load() > before })
	return conn
}

func (s *spareStand) spare(t *testing.T) C.SpareConn {
	t.Helper()
	spare := s.client.SpareConn()
	if spare == nil {
		t.Fatal("no spare connection beside one in use")
	}
	return spare
}

func TestSpareTakesThePlaceAndTheOldStreamGoesOn(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	if s.client.SpareConn() != nil {
		t.Fatal("a spare connection for a client without streams")
	}
	_ = s.open(t, ctx).Close()
	if s.client.SpareConn() != nil {
		t.Fatal("a spare connection beside an idle one")
	}
	first := s.open(t, ctx)
	spare := s.spare(t)
	_ = s.open(t, spare.Kept(ctx)).Close()
	if n := s.conns.len(); n != 1 {
		t.Fatalf("a stream for the kept connection went over a new one: %d", n)
	}
	_ = s.open(t, spare.Spare(ctx)).Close()
	if n := s.conns.len(); n != 2 {
		t.Fatalf("%d connections after a stream over the spare one, want 2", n)
	}
	_ = s.open(t, ctx).Close()
	if s.client.transports[0] != spare.(*spareConn).kept {
		t.Fatal("the spare connection is in the pool before Take")
	}
	if !spare.Take() {
		t.Fatal("the spare connection was not taken")
	}
	defer s.open(t, ctx).Close()
	if n := s.conns.len(); n != 2 {
		t.Fatalf("a stream after Take opened connection %d", n)
	}
	time.Sleep(5 * aside.Step)
	if s.conns.at(0).closed.Load() {
		t.Fatal("the old connection was closed under its stream")
	}
	_ = first.Close()
	time.Sleep(aside.Grace / 2)
	if s.conns.at(0).closed.Load() {
		t.Fatal("the old connection did not wait for what its last stream has yet to send")
	}
	waitFor(t, "the old connection stayed open after its last stream", func() bool { return s.conns.at(0).closed.Load() })
	if s.conns.at(1).closed.Load() {
		t.Fatal("the taken connection was closed too")
	}
}

func TestDroppedSpareLeavesTheConnectionInUse(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	defer s.open(t, ctx).Close()
	spare := s.spare(t)
	_ = s.open(t, spare.Spare(ctx)).Close()
	spare.Drop()
	waitFor(t, "the dropped connection stayed open", func() bool { return s.conns.at(1).closed.Load() })
	defer s.open(t, ctx).Close()
	if s.conns.len() != 2 || s.conns.at(0).closed.Load() {
		t.Fatal("the streams left the connection in use")
	}
}

func TestSpareIsNotTakenAfterTheClientCloses(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	defer s.open(t, ctx).Close()
	spare := s.spare(t)
	_ = s.open(t, spare.Spare(ctx)).Close()
	_ = s.client.Close()
	if spare.Take() {
		t.Fatal("taken by a closed client")
	}
	waitFor(t, "the spare connection outlived its client", func() bool { return s.conns.at(1).closed.Load() })
	if len(s.client.transports) != 0 {
		t.Fatal("a closed client has a connection")
	}
}

func TestNoSpareWhileTwoReplacedCarryStreams(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	for i := 0; i < aside.Limit; i++ {
		defer s.open(t, ctx).Close()
		if !s.spare(t).Take() {
			t.Fatal("not taken")
		}
	}
	defer s.open(t, ctx).Close()
	if s.client.SpareConn() != nil {
		t.Fatal("a spare connection past the limit")
	}
	if !s.client.Retire() {
		t.Fatal("the replaced connections keep the node on a stuck one")
	}
}

func TestSpareGoesRoundThePool(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	s.client.maxConnections = 2
	defer s.open(t, ctx).Close()
	defer s.open(t, ctx).Close()
	if s.conns.len() != 2 {
		t.Fatalf("%d connections, want 2", s.conns.len())
	}
	var kept [3]*Transport
	for i := range kept {
		spare := s.spare(t)
		kept[i] = spare.(*spareConn).kept
		spare.Drop()
	}
	if kept[0] == kept[1] || kept[0] != kept[2] {
		t.Fatal("one connection of the pool is compared over and over")
	}
}

func TestPinOfAnotherClientIsNotMine(t *testing.T) {
	mine, other, ctx := newSpareStand(t), newSpareStand(t), context.Background()
	defer other.open(t, ctx).Close()
	defer mine.open(t, other.spare(t).Spare(ctx)).Close()
	if mine.conns.len() != 1 || other.conns.len() != 1 {
		t.Fatal("a stream went over the connection of another client")
	}
}

func TestMovesAreNeverRefusedNorHoldRetireBack(t *testing.T) {
	s, ctx := newSpareStand(t), context.Background()
	s.client.Move()
	if setAside(s.client) != 0 {
		t.Fatal("a client without connections is counted")
	}
	var streams []net.Conn
	for i := 0; i < 4; i++ {
		streams = append(streams, s.open(t, ctx))
		s.client.Move()
	}
	defer s.open(t, ctx).Close()
	if s.conns.len() != 5 {
		t.Fatalf("%d connections, want a new one after every move", s.conns.len())
	}
	if !s.client.Retire() {
		t.Fatal("the connections moved from keep the node on a stuck one")
	}
	for i, stream := range streams {
		if s.conns.at(i).closed.Load() {
			t.Fatal("a connection was closed under its stream")
		}
		_ = stream.Close()
	}
	waitFor(t, "the connections moved from stayed open", func() bool {
		return s.conns.at(0).closed.Load() && s.conns.at(3).closed.Load()
	})
}
