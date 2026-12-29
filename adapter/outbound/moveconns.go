package outbound

import "github.com/metacubex/mihomo/log"

// MoveConns has the node's next streams open over new connections, the way to
// the server having changed; the streams of now go on over theirs.
func (p *autoCloseProxyAdapter) MoveConns() {
	if m, ok := p.ProxyAdapter.(interface{ MoveConns() }); ok {
		m.MoveConns()
	}
}

func (v *Vless) MoveConns() {
	if v.gunClient != nil {
		v.gunClient.Move()
	}
	if v.xhttpClient != nil {
		v.xhttpClient.Move()
	}
}

func (t *Trojan) MoveConns() {
	if t.gunClient != nil {
		t.gunClient.Move()
	}
}

func (v *Vmess) MoveConns() {
	if v.gunClient != nil {
		v.gunClient.Move()
	}
}

func (t *Tuic) MoveConns() {
	if t.client != nil {
		t.client.Move()
	}
}

func (h *Hysteria2) MoveConns() {
	next, err := h.conns.newClient()
	if err != nil {
		log.Warnln("[Hysteria2] %s: новое соединение после смены адаптера: %v", h.name, err)
		return
	}
	h.conns.mu.Lock()
	defer h.conns.mu.Unlock()
	h.conns.replaceLocked(&hy2Conn{client: next})
}
