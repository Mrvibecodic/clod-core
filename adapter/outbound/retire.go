package outbound

import C "github.com/metacubex/mihomo/constant"

// keeper is the client that carries the node's streams over connections it
// keeps, nil for a node that opens a connection per stream.
func (v *Vless) keeper() any {
	switch {
	case v.gunClient != nil:
		return v.gunClient
	case v.xhttpClient != nil:
		return v.xhttpClient
	}
	return nil
}

func (t *Trojan) keeper() any {
	if t.gunClient != nil {
		return t.gunClient
	}
	return nil
}

func (v *Vmess) keeper() any {
	if v.gunClient != nil {
		return v.gunClient
	}
	return nil
}

func (t *Tuic) keeper() any {
	if t.client != nil {
		return t.client
	}
	return nil
}

func (h *Hysteria2) keeper() any { return h }

func (h *Hysteria2) SpareConn() C.SpareConn { return h.conns.spareConn() }

func (p *autoCloseProxyAdapter) keeper() any {
	if k, ok := p.ProxyAdapter.(interface{ keeper() any }); ok {
		return k.keeper()
	}
	return nil
}

// RetireConns has the node's next streams open over new connections and
// reports whether it kept any: the streams of now go on over theirs.
func (p *autoCloseProxyAdapter) RetireConns() bool {
	k, ok := p.keeper().(interface{ Retire() bool })
	return ok && k.Retire()
}

// KeepsConns reports whether the node carries all its streams over connections
// it keeps: a new stream then opens no new connection.
func (p *autoCloseProxyAdapter) KeepsConns() bool {
	k := p.keeper()
	if pool, ok := k.(interface{ Pooled() bool }); ok && !pool.Pooled() {
		return false
	}
	_, ok := k.(interface{ Retire() bool })
	return ok
}

// SpareConn opens a new connection beside the one the node's streams use, nil
// if they use none or the node keeps none.
func (p *autoCloseProxyAdapter) SpareConn() C.SpareConn {
	if k, ok := p.keeper().(interface{ SpareConn() C.SpareConn }); ok {
		return k.SpareConn()
	}
	return nil
}
