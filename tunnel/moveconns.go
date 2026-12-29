package tunnel

import C "github.com/metacubex/mihomo/constant"

func moveConns() {
	configMux.RLock()
	all, sets := proxies, providers
	configMux.RUnlock()
	moved := map[C.ProxyAdapter]struct{}{}
	move := func(p C.Proxy) {
		node, ok := p.Adapter().(interface{ MoveConns() })
		if !ok {
			return
		}
		if _, again := moved[p.Adapter()]; again {
			return
		}
		moved[p.Adapter()] = struct{}{}
		node.MoveConns()
	}
	for _, p := range all {
		move(p)
	}
	for _, set := range sets {
		for _, p := range set.Proxies() {
			move(p)
		}
	}
}
