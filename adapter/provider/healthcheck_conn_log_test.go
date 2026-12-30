package provider

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

func logged(t *testing.T, f func()) []string {
	t.Helper()
	sub := log.Subscribe()
	defer log.UnSubscribe(sub)
	f()
	var lines []string
	for {
		select {
		case e := <-sub:
			lines = append(lines, e.Payload)
		case <-time.After(200 * time.Millisecond):
			return lines
		}
	}
}

func listen(t *testing.T) (net.Listener, int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener, listener.Addr().(*net.TCPAddr).Port
}

// closedPort is one nobody listens on: a port just freed may be taken by
// another test.
func closedPort(*testing.T) int { return 1 }

func testTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}}
}

// silentServer never answers a request. handshakeAfter is how long the n-th
// connection waits for its TLS handshake, negative for one that gets none.
func silentServer(t *testing.T, handshakeAfter func(n int) time.Duration) int {
	t.Helper()
	listener, port := listen(t)
	config := testTLSConfig(t)
	go func() {
		for n := 0; ; n++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(wait time.Duration) {
				defer conn.Close()
				if wait >= 0 {
					time.Sleep(wait)
					conn = tls.Server(conn, config)
				}
				_, _ = io.Copy(io.Discard, conn)
			}(handshakeAfter(n))
		}
	}()
	return port
}

func handshakes(int) time.Duration   { return 0 }
func noHandshakes(int) time.Duration { return -1 }

func notFoundServer(t *testing.T) int {
	t.Helper()
	listener, port := listen(t)
	server := &http.Server{Handler: http.NotFoundHandler(), TLSConfig: testTLSConfig(t)}
	t.Cleanup(func() { _ = server.Close() })
	go func() { _ = server.ServeTLS(listener, "", "") }()
	return port
}

func keptVless(t *testing.T, network string, port int, change func(*outbound.VlessOption)) (outbound.ProxyAdapter, *adapter.Proxy) {
	t.Helper()
	option := outbound.VlessOption{
		Name: "node", Server: "127.0.0.1", Port: port, UUID: "11111111-1111-4111-8111-111111111111",
		TLS: true, SkipCertVerify: true, ServerName: "example.com", Network: network,
	}
	if network == "xhttp" {
		option.ALPN = []string{"h2"}
		option.XHTTPOpts = outbound.XHTTPOptions{Path: "/", Mode: "stream-one", ReuseSettings: &outbound.XHTTPReuseSettings{MaxConnections: "1"}}
	}
	if change != nil {
		change(&option)
	}
	vless, err := outbound.NewVless(option)
	if err != nil {
		t.Fatal(err)
	}
	node := outbound.NewAutoCloseProxyAdapter(vless)
	t.Cleanup(func() { _ = node.Close() })
	return node, adapter.NewProxy(node)
}

const connTestURL = "http://example.com/generate_204"

func failedProbe(t *testing.T, proxy *adapter.Proxy) string {
	t.Helper()
	hc := NewHealthCheck([]C.Proxy{proxy}, connTestURL, 700, 0, false, nil)
	t.Cleanup(hc.close)
	_, result := hc.probe(proxy, connTestURL, nil)
	if result == nil || result.OK() {
		t.Fatalf("result %v, want a failure", result)
	}
	return result.String()
}

func openStream(t *testing.T, node outbound.ProxyAdapter) {
	t.Helper()
	conn, err := node.DialContext(context.Background(), &C.Metadata{Host: "example.com", DstPort: 80})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
}

// A probe that failed over a new connection says how far that connection got,
// and no more: what came over it is in the error.
func TestAFailedProbeSaysHowFarItsNewConnectionGot(t *testing.T) {
	for _, network := range []string{"grpc", "xhttp"} {
		for _, tc := range []struct {
			name string
			port func(*testing.T) int
			want string
		}{
			{"closed port", closedPort, "новое соединение: TCP до узла не установлен"},
			{"no handshake", func(t *testing.T) int { return silentServer(t, noHandshakes) }, "новое соединение: рукопожатие не завершено"},
			{"no answer", func(t *testing.T) int { return silentServer(t, handshakes) }, "новое соединение открыто"},
			{"answer 404", notFoundServer, "новое соединение открыто"},
		} {
			t.Run(network+" "+tc.name, func(t *testing.T) {
				_, proxy := keptVless(t, network, tc.port(t), nil)
				if got := failedProbe(t, proxy); !strings.HasSuffix(got, "; "+tc.want) {
					t.Fatalf("got %q, want it to end with %q", got, tc.want)
				}
			})
		}
	}
}

// A handshake begun before the probe asked for a new connection is not that
// connection's, however late it ends.
func TestAFailedProbeDoesNotTellOfAnOlderConnection(t *testing.T) {
	for _, network := range []string{"grpc", "xhttp"} {
		t.Run(network, func(t *testing.T) {
			port := silentServer(t, func(n int) time.Duration {
				if n == 0 {
					return 1400 * time.Millisecond
				}
				return -1
			})
			node, proxy := keptVless(t, network, port, nil)
			go func() {
				conn, err := node.DialContext(context.Background(), &C.Metadata{Host: "example.com", DstPort: 80})
				if err == nil {
					defer conn.Close()
					time.Sleep(3 * time.Second)
				}
			}()
			time.Sleep(200 * time.Millisecond)
			if got := failedProbe(t, proxy); !strings.HasSuffix(got, "; новое соединение: рукопожатие не завершено") {
				t.Fatalf("got %q", got)
			}
		})
	}
}

func TestAFailedProbeSaysThatTheLimitKeptItFromANewConnection(t *testing.T) {
	for _, network := range []string{"grpc", "xhttp"} {
		t.Run(network, func(t *testing.T) {
			node, proxy := keptVless(t, network, silentServer(t, handshakes), nil)
			for i := 0; i < 3; i++ {
				openStream(t, node)
				if i < 2 && !retireConns(proxy) {
					t.Fatal("the connection was not set aside")
				}
			}
			if got := failedProbe(t, proxy); !strings.HasSuffix(got, "; новое соединение не открыто: достигнут предел отложенных") {
				t.Fatalf("got %q", got)
			}
		})
	}
}

// At the limit a transport that has no connection yet dials for the probe: it
// is the node that does not answer then, not the limit.
func TestAFailedProbeAtTheLimitTellsOfTheConnectionItDialed(t *testing.T) {
	for _, network := range []string{"grpc", "xhttp"} {
		network := network
		t.Run(network, func(t *testing.T) {
			t.Parallel()
			node, proxy := keptVless(t, network, silentServer(t, func(n int) time.Duration {
				if n < 2 {
					return 0
				}
				return -1
			}), nil)
			for i := 0; i < 2; i++ {
				openStream(t, node)
				time.Sleep(200 * time.Millisecond)
				if !retireConns(proxy) {
					t.Fatal("the connection was not set aside")
				}
			}
			stop := make(chan struct{})
			defer close(stop)
			go func() {
				for {
					go func() {
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						defer cancel()
						conn, err := node.DialContext(ctx, &C.Metadata{Host: "example.com", DstPort: 80})
						if err != nil {
							return
						}
						defer conn.Close()
						select {
						case <-stop:
						case <-ctx.Done():
						}
					}()
					select {
					case <-stop:
						return
					case <-time.After(300 * time.Millisecond):
					}
				}
			}()
			time.Sleep(500 * time.Millisecond)
			hc := NewHealthCheck([]C.Proxy{proxy}, connTestURL, 4000, 0, false, nil)
			t.Cleanup(hc.close)
			_, result := hc.probe(proxy, connTestURL, nil)
			if got := result.String(); !strings.HasSuffix(got, "; новое соединение: рукопожатие не завершено") {
				t.Fatalf("got %q", got)
			}
		})
	}
}

// A node whose connections are not watched says nothing of them, dead with an
// empty pool included: there is no limit to blame.
func TestAFailedProbeKeepsSilentOfConnectionsItDoesNotKnow(t *testing.T) {
	download := func(option *outbound.VlessOption) {
		port := closedPort(t)
		option.XHTTPOpts.Mode = "stream-up"
		option.XHTTPOpts.DownloadSettings = &outbound.XHTTPDownloadSettings{Port: &port}
	}
	for _, tc := range []struct {
		name, network string
		change        func(*outbound.VlessOption)
	}{
		{"h3", "xhttp", func(option *outbound.VlessOption) { option.ALPN = []string{"h3"} }},
		{"http/1.1", "xhttp", func(option *outbound.VlessOption) { option.ALPN = []string{"http/1.1"} }},
		{"download-settings", "xhttp", download},
		{"tfo grpc", "grpc", func(option *outbound.VlessOption) { option.TFO = true }},
		{"tfo xhttp", "xhttp", func(option *outbound.VlessOption) { option.TFO = true }},
		{"dialer-proxy", "grpc", func(option *outbound.VlessOption) { option.DialerProxy = "front" }},
	} {
		for _, dead := range []bool{false, true} {
			t.Run(tc.name, func(t *testing.T) {
				_, proxy := keptVless(t, tc.network, closedPort(t), tc.change)
				if dead {
					proxy.RecordProbe(connTestURL, &C.ProbeResult{Held: true, Time: time.Now(), Err: errProbeFailed, Stage: C.ProbeStageDial})
				}
				if got := failedProbe(t, proxy); strings.Contains(got, "новое соединение") {
					t.Fatalf("got %q", got)
				}
			})
		}
	}
}

// frontedNode is a node of another kind that reaches its server through a
// VLESS node with the context of the probe.
type frontedNode struct {
	outbound.ProxyAdapter
}

func (frontedNode) Type() C.AdapterType { return C.Tuic }

func (frontedNode) KeepsConns() bool { return true }

func TestAFailedProbeDoesNotTellOfTheConnectionOfItsFrontNode(t *testing.T) {
	front, _ := keptVless(t, "grpc", closedPort(t), nil)
	if got := failedProbe(t, adapter.NewProxy(frontedNode{front})); strings.Contains(got, "новое соединение") {
		t.Fatalf("got %q", got)
	}
}

// The line of a live node that did not answer carries no delay of an earlier
// round.
func TestTheRoundDoesNotLogAnOldDelayOfANodeThatDidNotAnswer(t *testing.T) {
	target := newProbeTarget(t, 0, "stall", "stall")
	proxy := adapter.NewProxy(outbound.NewDirect())
	proxy.RecordProbe(target.url(), &C.ProbeResult{Held: true, Time: time.Now(), Delay: 222, Satisfied: true})
	hc := NewHealthCheck([]C.Proxy{proxy}, target.url(), 700, 0, false, nil)
	t.Cleanup(hc.close)
	var checked []string
	for _, line := range logged(t, hc.check) {
		if strings.HasPrefix(line, "Health Checked, ") {
			checked = append(checked, line)
		}
	}
	if len(checked) != 1 || !strings.Contains(checked[0], "не ответил") || strings.Contains(checked[0], "delay:") {
		t.Fatalf("logged %q", checked)
	}
}
