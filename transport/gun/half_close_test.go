package gun

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/metacubex/http/httptest"
)

// halfCloseReply отправляет через Relay размер байт, заканчивает отправку и возвращает ответ.
func halfCloseReply(t *testing.T, tunnel net.Conn, size int) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if inbound, err := listener.Accept(); err == nil {
			N.Relay(inbound, tunnel)
		} else {
			_ = tunnel.Close()
		}
	}()
	app, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	_ = app.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err = app.Write(make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err = app.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	reply, _ := io.ReadAll(app)
	return string(reply)
}

// replyAfterEOF отвечает, сколько байт пришло, только когда отправка закончилась.
func replyAfterEOF(conn io.ReadWriter) {
	n, err := io.Copy(io.Discard, conn)
	if err == nil {
		_, _ = fmt.Fprintf(conn, "got %d", n)
	}
}

func TestReplyAfterTheUploadEnds(t *testing.T) {
	srv := httptest.NewUnstartedServer(NewServerHandler(ServerOption{ServiceName: "svc", ConnHandler: func(conn net.Conn) {
		defer conn.Close()
		replyAfterEOF(conn)
	}}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	tr := NewTransport(func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, ClientFingerprint: "chrome", NextProtos: []string{"h2"}}, &Config{ServiceName: "svc", Host: "example.com"})
	defer tr.Close()
	conn, err := tr.Dial()
	if err != nil {
		t.Fatal(err)
	}
	if reply := halfCloseReply(t, conn, 300_000); reply != "got 300000" {
		t.Fatalf("ответ %q", reply)
	}
}
