package outbound

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/ech"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/sing-quic/hysteria2"
	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/network"
	"github.com/metacubex/tls"
)

func newTestHy2Conns(t *testing.T) *hy2Conns {
	t.Helper()
	grace := hy2AsideGrace
	hy2AsideGrace = 20 * time.Millisecond
	t.Cleanup(func() { hy2AsideGrace = grace })
	conns, err := newHy2Conns(func() (*hysteria2.Client, error) {
		return hysteria2.NewClient(hysteria2.ClientOptions{Context: context.Background(), TLSConfig: &tls.Config{}})
	})
	if err != nil {
		t.Fatal(err)
	}
	return conns
}

func hy2Take(t *testing.T, s *hy2Conns, ctx context.Context) (*hysteria2.Client, func()) {
	t.Helper()
	client, done, err := s.take(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return client, done
}

func (s *hy2Conns) asideNow() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.aside)
}

func TestHy2SpareTakesThePlaceAndTheOldStreamGoesOn(t *testing.T) {
	s, ctx := newTestHy2Conns(t), context.Background()
	if s.spareConn() != nil {
		t.Fatal("a spare connection for a node without streams")
	}
	first, endFirst := hy2Take(t, s, ctx)
	spare := s.spareConn()
	if spare == nil {
		t.Fatal("no spare connection beside one in use")
	}
	kept, endKept := hy2Take(t, s, spare.Kept(ctx))
	over, endOver := hy2Take(t, s, spare.Spare(ctx))
	if kept != first || over == first {
		t.Fatal("the streams compared went over the wrong connections")
	}
	endKept()
	endKept()
	endOver()
	if !spare.Take() {
		t.Fatal("the spare connection was not taken")
	}
	next, endNext := hy2Take(t, s, ctx)
	defer endNext()
	if next != over {
		t.Fatal("the next stream did not go over the taken connection")
	}
	time.Sleep(3 * hy2AsideGrace)
	if s.asideNow() != 1 {
		t.Fatal("the old connection was let go under its stream")
	}
	endFirst()
	for deadline := time.Now().Add(2 * time.Second); s.asideNow() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the old connection was kept after its last stream")
		}
	}
}

func TestHy2SpareIsNotTakenAfterTheNodeCloses(t *testing.T) {
	s, ctx := newTestHy2Conns(t), context.Background()
	_, end := hy2Take(t, s, ctx)
	defer end()
	spare := s.spareConn()
	s.closeAll(nil)
	if _, _, err := s.take(spare.Kept(ctx)); err == nil {
		t.Fatal("a comparison dials for a closed node")
	}
	if spare.Take() {
		t.Fatal("taken by a closed node")
	}
}

func TestHy2NoSpareWhileTwoReplacedCarryStreams(t *testing.T) {
	s, ctx := newTestHy2Conns(t), context.Background()
	for i := 0; i < hy2AsideLimit; i++ {
		_, end := hy2Take(t, s, ctx)
		defer end()
		if spare := s.spareConn(); spare == nil || !spare.Take() {
			t.Fatal("not taken")
		}
	}
	_, end := hy2Take(t, s, ctx)
	defer end()
	if s.spareConn() != nil {
		t.Fatal("a spare connection past the limit")
	}
}

func TestHy2IdleConnectionStaysForAStreamThatComesBackToIt(t *testing.T) {
	s, ctx := newTestHy2Conns(t), context.Background()
	_, endFirst := hy2Take(t, s, ctx)
	spare := s.spareConn()
	if !s.spareConn().Take() {
		t.Fatal("not taken")
	}
	endFirst()
	_, end := hy2Take(t, s, spare.Kept(ctx))
	time.Sleep(4 * hy2AsideGrace)
	if s.asideNow() != 1 {
		t.Fatal("the connection was let go under a stream")
	}
	end()
	for deadline := time.Now().Add(2 * time.Second); s.asideNow() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the connection was kept after its last stream")
		}
	}
}

// A stream that dials after its connection was closed opens another one, and
// that one goes with the stream.
func TestHy2LateStreamLeavesNoConnection(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	ctx := context.Background()
	client, end, err := node.conns.take(ctx)
	if err != nil {
		t.Fatal(err)
	}
	node.conns.closeAll(errors.New("closed"))
	time.Sleep(100 * time.Millisecond)
	conn, err := client.DialConn(ctx, M.ParseSocksaddr("192.0.2.1:80"))
	if err != nil {
		t.Fatal(err)
	}
	sockets.wait(t, "o")
	_ = conn.Close()
	end()
	sockets.wait(t, "x")
}

// The network is gone while a stream dials: neither the reset nor the next
// streams wait for that dial.
func TestHy2ResetDoesNotWaitForADial(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	sockets.lost.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		if conn, err := node.DialContext(ctx, hy2Target); err == nil {
			_ = conn.Close()
		}
	}()
	sockets.wait(t, "o")
	time.Sleep(100 * time.Millisecond)
	sockets.lost.Store(false)
	start := time.Now()
	node.conns.closeAll(errors.New("network changed"))
	conn := hy2Open(t, node, context.Background())
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the first stream after a reset took %s", took)
	}
	_ = conn.Close()
	<-ended
	sockets.wait(t, "xo")
}

// hy2Echo is a Hysteria2 server that sends back what it gets.
type hy2Echo struct{}

func (hy2Echo) NewConnection(_ context.Context, conn net.Conn, _ M.Metadata) error {
	defer conn.Close()
	_, _ = io.Copy(conn, conn)
	return nil
}

func (hy2Echo) NewPacketConnection(_ context.Context, conn network.PacketConn, _ M.Metadata) error {
	defer conn.Close()
	for {
		buffer := buf.NewPacket()
		to, err := conn.ReadPacket(buffer)
		if err != nil {
			buffer.Release()
			return nil
		}
		if err = conn.WritePacket(buffer, to); err != nil {
			return nil
		}
	}
}

func (hy2Echo) NewError(context.Context, error) {}

// hy2Sockets keeps the sockets a node opens: one per connection.
type hy2Sockets struct {
	mu   sync.Mutex
	open []*atomic.Bool
	lost atomic.Bool // sockets opened while set send nothing
}

type hy2Socket struct {
	*net.UDPConn
	open *atomic.Bool
	lost bool
}

func (s *hy2Socket) WriteTo(b []byte, addr net.Addr) (int, error) {
	if s.lost {
		return len(b), nil
	}
	return s.UDPConn.WriteTo(b, addr)
}

func (s *hy2Socket) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (int, int, error) {
	if s.lost {
		return len(b), len(oob), nil
	}
	return s.UDPConn.WriteMsgUDP(b, oob, addr)
}

func (s *hy2Socket) Close() error {
	s.open.Store(false)
	return s.UDPConn.Close()
}

func (s *hy2Sockets) DialContext(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("not needed")
}

func (s *hy2Sockets) ListenPacket(context.Context, string, string, netip.AddrPort) (net.PacketConn, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	open := new(atomic.Bool)
	open.Store(true)
	s.mu.Lock()
	s.open = append(s.open, open)
	s.mu.Unlock()
	return &hy2Socket{conn, open, s.lost.Load()}, nil
}

func (s *hy2Sockets) state() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := ""
	for _, open := range s.open {
		if open.Load() {
			state += "o"
		} else {
			state += "x"
		}
	}
	return state
}

func (s *hy2Sockets) wait(t *testing.T, want string) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); s.state() != want; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("connections %q, want %q", s.state(), want)
		}
	}
}

func newHy2Node(t *testing.T, option Hysteria2Option) (*Hysteria2, *hy2Sockets) {
	t.Helper()
	grace := hy2AsideGrace
	hy2AsideGrace = 50 * time.Millisecond
	t.Cleanup(func() { hy2AsideGrace = grace })
	certificate, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(certificate), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	service, err := hysteria2.NewService[string](hysteria2.ServiceOptions{
		Context:   context.Background(),
		Logger:    logger.NOP(),
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h3"}, MinVersion: tls.VersionTLS13},
		Handler:   hy2Echo{},
	})
	if err != nil {
		t.Fatal(err)
	}
	service.UpdateUsers([]string{"user"}, []string{"password"})
	listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if err = service.Start(listener); err != nil {
		t.Fatal(err)
	}
	sockets := &hy2Sockets{}
	option.Name, option.Server, option.Port = "node", "127.0.0.1", listener.LocalAddr().(*net.UDPAddr).Port
	option.Password, option.SkipCertVerify, option.DialerForAPI = "password", true, sockets
	node, err := NewHysteria2(option)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = node.Close()
		_ = service.Close()
		_ = listener.Close()
	})
	return node, sockets
}

var hy2Target = &C.Metadata{NetWork: C.TCP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 80}

func hy2Open(t *testing.T, node *Hysteria2, ctx context.Context) C.Conn {
	t.Helper()
	conn, err := node.DialContext(ctx, hy2Target)
	if err != nil {
		t.Fatal(err)
	}
	hy2Say(t, conn)
	return conn
}

func hy2Say(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	word := []byte("hello")
	if _, err := conn.Write(word); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, word); err != nil || string(word) != "hello" {
		t.Fatal(string(word), err)
	}
}

func TestHy2StreamsGoOnAfterASwap(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	ctx := context.Background()
	first := hy2Open(t, node, ctx)
	packets, err := node.ListenPacketContext(ctx, hy2Target)
	if err != nil {
		t.Fatal(err)
	}
	if !node.SpareConn().Take() {
		t.Fatal("not taken")
	}
	second := hy2Open(t, node, ctx)
	defer second.Close()
	hy2Say(t, first)
	sockets.wait(t, "oo")
	_ = first.Close()
	time.Sleep(4 * hy2AsideGrace)
	if state := sockets.state(); state != "oo" {
		t.Fatalf("connections %q: closed under a packet session", state)
	}
	_ = packets.Close()
	sockets.wait(t, "xo")
	hy2Say(t, second)
	if !node.SpareConn().Take() {
		t.Fatal("not taken")
	}
	defer hy2Open(t, node, ctx).Close()
	sockets.wait(t, "xoo")
	_ = node.Close()
	sockets.wait(t, "xxx")
}

func TestHy2PinnedToAClosedConnectionOpensNone(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	ctx := context.Background()
	first := hy2Open(t, node, ctx)
	spare := node.SpareConn()
	_ = hy2Open(t, node, spare.Spare(ctx)).Close()
	sockets.wait(t, "oo")
	if !node.SpareConn().Take() {
		t.Fatal("not taken")
	}
	_ = first.Close()
	sockets.wait(t, "xo")
	if _, err := node.DialContext(spare.Kept(ctx), hy2Target); err == nil {
		t.Fatal("a stream over a closed connection")
	}
	if spare.Take() {
		t.Fatal("took the place of a connection that is gone")
	}
	sockets.wait(t, "xx")
	if _, err := node.DialContext(spare.Spare(ctx), hy2Target); err == nil {
		t.Fatal("a stream over a dropped connection")
	}
}

func TestHy2TwoConnectionsDialAtOnce(t *testing.T) {
	config, _, err := ech.GenECHConfig("example.com")
	if err != nil {
		t.Fatal(err)
	}
	node, _ := newHy2Node(t, Hysteria2Option{ECHOpts: ECHOptions{Enable: true, Config: config}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, end, _ := node.conns.take(ctx)
	defer end()
	spare := node.SpareConn()
	defer spare.Drop()
	var both sync.WaitGroup
	for _, ctx := range []context.Context{spare.Kept(ctx), spare.Spare(ctx)} {
		ctx := ctx
		both.Add(1)
		go func() {
			defer both.Done()
			for i := 0; i < 5; i++ {
				if conn, err := node.DialContext(ctx, hy2Target); err == nil {
					_ = conn.Close()
				}
			}
		}()
	}
	both.Wait()
}
