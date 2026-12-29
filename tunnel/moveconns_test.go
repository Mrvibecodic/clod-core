package tunnel

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type movingNode struct {
	C.ProxyAdapter
	moved int
}

func (n *movingNode) MoveConns() { n.moved++ }

type nodeSet struct {
	P.ProxyProvider
	nodes []C.Proxy
}

func (s nodeSet) Proxies() []C.Proxy { return s.nodes }

func TestMoveConnsReachesEveryNodeOnce(t *testing.T) {
	both, own := &movingNode{}, &movingNode{}
	shared := &fakeProxy{name: "both", adapter: both}
	UpdateProxies(
		map[string]C.Proxy{"both": shared, "plain": node("plain")},
		map[string]P.ProxyProvider{"set": nodeSet{nodes: []C.Proxy{shared, &fakeProxy{name: "own", adapter: own}}}},
	)
	defer UpdateProxies(map[string]C.Proxy{}, nil)
	C.MoveConns()
	if both.moved != 1 || own.moved != 1 {
		t.Fatalf("moved %d and %d times, want once each", both.moved, own.moved)
	}
}
