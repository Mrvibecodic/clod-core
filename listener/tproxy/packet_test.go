package tproxy

import (
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/nat"
	C "github.com/metacubex/mihomo/constant"
)

type natTunnel struct {
	C.Tunnel
	table C.NatTable
}

func (t natTunnel) NatTable() C.NatTable { return t.table }

type noSource struct{}

func (noSource) Send(C.PacketAdapter) bool { return true }

// The flows of one source may have replies from one address at the same time.
func TestRepliesOfSeveralFlowsShareASocket(t *testing.T) {
	table := nat.New()
	app, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	local := app.LocalAddr().(*net.UDPAddr).AddrPort()
	table.GetOrCreate(local.String(), func() C.PacketSource { return noSource{} })
	for i := 0; i < 2000; i++ {
		remote := netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 5}), uint16(20000+i%1000))
		conns := make([]*net.UDPConn, 4)
		errs := make([]error, len(conns))
		var wg sync.WaitGroup
		for j := range conns {
			j := j
			wg.Add(1)
			go func() {
				defer wg.Done()
				conns[j], errs[j] = createOrGetLocalConn(remote, local, natTunnel{table: table})
			}()
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d: a flow waits forever", i)
		}
		for j := range conns {
			if errs[j] != nil {
				t.Skip("no transparent sockets here: ", errs[j])
			}
			if conns[j] != conns[0] {
				t.Fatal("two sockets for one address")
			}
		}
		_ = conns[0].Close()
		table.DeleteForLocalConn(local.String(), remote.String())
	}
}

// A flow that ends closes the socket under the replies of the others.
func TestReplySurvivesTheEndOfAnotherFlow(t *testing.T) {
	table := nat.New()
	app, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	local := app.LocalAddr().(*net.UDPAddr).AddrPort()
	table.GetOrCreate(local.String(), func() C.PacketSource { return noSource{} })
	remote := netip.MustParseAddrPort("127.0.0.6:20000")
	p := &packet{lAddr: local, tunnel: natTunnel{table: table}}
	if _, err := p.WriteBack([]byte("x"), net.UDPAddrFromAddrPort(remote)); err != nil {
		t.Skip("no transparent sockets here: ", err)
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Microsecond):
			}
			if conn := table.GetForLocalConn(local.String(), remote.String()); conn != nil {
				table.DeleteForLocalConn(local.String(), remote.String())
				_ = conn.Close()
			}
		}
	}()
	for i := 0; i < 20000; i++ {
		if _, err := p.WriteBack([]byte("x"), net.UDPAddrFromAddrPort(remote)); errors.Is(err, net.ErrClosed) {
			t.Fatalf("reply %d: %v", i, err)
		}
	}
	close(stop)
	<-stopped
	if conn := table.GetForLocalConn(local.String(), remote.String()); conn != nil {
		_ = conn.Close()
	}
}
