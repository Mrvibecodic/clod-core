package outbound

import (
	"context"
	"testing"
)

func TestHy2NodeMovesEveryTime(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	ctx, want := context.Background(), ""
	for i := 0; i < 4; i++ {
		conn := hy2Open(t, node, ctx)
		defer conn.Close()
		want += "o"
		sockets.wait(t, want)
		node.MoveConns()
		hy2Say(t, conn)
	}
	_ = node.Close()
	sockets.wait(t, "xxxx")
}

func TestHy2NodeMovesWithoutStreams(t *testing.T) {
	node, sockets := newHy2Node(t, Hysteria2Option{})
	ctx := context.Background()
	_ = hy2Open(t, node, ctx).Close()
	node.MoveConns()
	defer hy2Open(t, node, ctx).Close()
	sockets.wait(t, "xo")
}

func TestGrpcNodesMove(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	vmess, err := NewVmess(VmessOption{Name: "node", Server: "127.0.0.1", Port: 1, Cipher: "auto", Network: "grpc", UUID: id})
	if err != nil {
		t.Fatal(err)
	}
	vless, err := NewVless(VlessOption{Name: "node", Server: "127.0.0.1", Port: 1, TLS: true, Network: "grpc", UUID: id})
	if err != nil {
		t.Fatal(err)
	}
	trojan, err := NewTrojan(TrojanOption{Name: "node", Server: "127.0.0.1", Port: 1, Network: "grpc", Password: id})
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range []interface {
		grpcNode
		ProxyAdapter
	}{vmess, vless, trojan} {
		conn, err := node.dialContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		NewAutoCloseProxyAdapter(node).(interface{ MoveConns() }).MoveConns()
		if node.SpareConn() != nil {
			t.Fatalf("%s: the pool still has the old connection", node.Type())
		}
		_ = conn.Close()
		_ = node.Close()
	}
}
