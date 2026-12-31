package xhttp

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	tlsC "github.com/metacubex/mihomo/component/tls"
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
	for _, mode := range []string{"stream-one", "stream-up"} {
		t.Run(mode, func(t *testing.T) {
			client, _ := recordTestClient(t, mode, tlsC.Chrome, func(conn net.Conn) {
				defer conn.Close()
				replyAfterEOF(conn)
			})
			conn, err := client.Dial(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if reply := halfCloseReply(t, conn, 300_000); reply != "got 300000" {
				t.Fatalf("ответ %q", reply)
			}
		})
	}
}

// В packet-up серверу нечем сообщить о конце отправки: соединение закрывается
// сразу, а не ждёт ответа, которого не будет.
func TestPacketUpClosesWhenTheUploadEnds(t *testing.T) {
	client, _ := recordTestClient(t, "packet-up", tlsC.Chrome, func(conn net.Conn) {
		defer conn.Close()
		replyAfterEOF(conn)
	})
	conn, err := client.Dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if reply := halfCloseReply(t, conn, 1000); reply != "" {
		t.Fatalf("ответ %q", reply)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("закрылось через %v", took)
	}
}
