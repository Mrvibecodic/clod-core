package outbound

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/xhttp"
)

func TestXHTTPBrowser(t *testing.T) {
	for _, tc := range []struct {
		alpn []string
		want string
	}{{nil, "firefox"}, {[]string{"h2"}, "firefox"}, {[]string{"h3"}, "chrome"}, {[]string{"h3", "h2"}, "firefox"}} {
		if got := xhttpBrowser("firefox", tc.alpn); got != tc.want {
			t.Errorf("%v: got %s", tc.alpn, got)
		}
	}
}

func TestXHTTPHeadersOfBothDirections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	agents := make(chan [2]string, 16)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		agents <- [2]string{r.Method, r.UserAgent()}
		w.(http.Flusher).Flush()
		_, _ = io.Copy(io.Discard, r.Body)
	}), Protocols: new(http.Protocols)}
	srv.Protocols.SetUnencryptedHTTP2(true)
	go srv.Serve(ln)
	defer srv.Close()

	download := "safari"
	node, err := NewVless(VlessOption{
		Name: "node", Server: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, UUID: "b831381d-6324-4d53-ad4f-8cda48b30811",
		Network: "xhttp", ClientFingerprint: "firefox",
		XHTTPOpts: XHTTPOptions{Path: "/", Mode: "stream-up", DownloadSettings: &XHTTPDownloadSettings{ClientFingerprint: &download}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := node.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 80})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go conn.Write([]byte("hello"))
	want := map[string]string{http.MethodPost: xhttp.FirefoxUA, http.MethodGet: xhttp.SafariUA}
	for len(want) > 0 {
		select {
		case got := <-agents:
			if got[1] != want[got[0]] {
				t.Fatalf("%s came with %q", got[0], got[1])
			}
			delete(want, got[0])
		case <-ctx.Done():
			t.Fatalf("never came: %v", want)
		}
	}
}
