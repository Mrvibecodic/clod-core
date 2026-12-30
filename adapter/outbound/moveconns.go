package outbound

import "github.com/metacubex/mihomo/log"

// MoveConns has the node's next streams open over new connections, the way to
// the server having changed; the streams of now go on over theirs.
func (p *autoCloseProxyAdapter) MoveConns() {
	if k, ok := p.keeper().(interface{ Move() }); ok {
		k.Move()
	}
}

func (h *Hysteria2) Move() {
	next, err := h.conns.newClient()
	if err != nil {
		log.Warnln("[Hysteria2] %s: новое соединение после смены адаптера: %v", h.name, err)
		return
	}
	h.conns.mu.Lock()
	defer h.conns.mu.Unlock()
	h.conns.replaceLocked(&hy2Conn{client: next})
}
