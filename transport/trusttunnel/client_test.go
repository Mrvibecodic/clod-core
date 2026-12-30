package trusttunnel

import (
	"context"
	"testing"

	"github.com/metacubex/mihomo/transport/vmess"
)

func TestResetNetworkEndsTheClients(t *testing.T) {
	pool, err := NewPoolClient(context.Background(), ClientOptions{TLSConfig: &vmess.TLSConfig{}, HealthCheck: true})
	if err != nil {
		t.Fatal(err)
	}
	old := pool.clients[0]
	old.startOnce.Do(old.start)
	pool.ResetNetwork()
	if old.ctx.Err() == nil {
		t.Fatal("the health check loop of a client left goes on")
	}
	if next, err := pool.getClient(); err != nil || next == old || next.ctx.Err() != nil {
		t.Fatalf("no new client after the reset: %v", err)
	}
}
