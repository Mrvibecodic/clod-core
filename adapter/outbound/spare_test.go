package outbound

import (
	"context"
	"net"
	"testing"
)

type grpcNode interface {
	dialContext(ctx context.Context) (net.Conn, error)
	ProxyAdapter
}

// kept is the node as the core holds it, without the finalizer that closes it.
func kept(node ProxyAdapter) *autoCloseProxyAdapter {
	return &autoCloseProxyAdapter{ProxyAdapter: node}
}

func TestGrpcNodesFollowThePin(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	for name, open := range map[string]func() (grpcNode, error){
		"vmess": func() (grpcNode, error) {
			return NewVmess(VmessOption{Name: "node", Server: "127.0.0.1", Port: 1, Cipher: "auto", Network: "grpc", UUID: id})
		},
		"vless": func() (grpcNode, error) {
			return NewVless(VlessOption{Name: "node", Server: "127.0.0.1", Port: 1, TLS: true, Network: "grpc", UUID: id})
		},
		"trojan": func() (grpcNode, error) {
			return NewTrojan(TrojanOption{Name: "node", Server: "127.0.0.1", Port: 1, Network: "grpc", Password: id})
		},
	} {
		t.Run(name, func(t *testing.T) {
			node, err := open()
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			ctx := context.Background()
			first, err := node.dialContext(ctx)
			if err != nil {
				t.Fatal(err)
			}
			spare := kept(node).SpareConn()
			if spare == nil {
				t.Fatal("no spare connection beside one in use")
			}
			defer spare.Drop()
			over, err := node.dialContext(spare.Spare(ctx))
			if err != nil {
				t.Fatal(err)
			}
			defer over.Close()
			_ = first.Close()
			if kept(node).SpareConn() != nil {
				t.Fatal("the stream for the spare connection went over the one in use")
			}
		})
	}
}
