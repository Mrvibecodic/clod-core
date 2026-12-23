package encryption

import (
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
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
	private, public, _, err := GenX25519("")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"native", "random"} {
		t.Run(mode, func(t *testing.T) {
			server, err := NewServer("mlkem768x25519plus." + mode + ".600s." + private)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			client, err := NewClient("mlkem768x25519plus." + mode + ".0rtt." + public)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			go func() {
				for {
					raw, err := listener.Accept()
					if err != nil {
						return
					}
					go func() {
						defer raw.Close()
						if conn, err := server.Handshake(raw, nil); err == nil {
							replyAfterEOF(conn)
						}
					}()
				}
			}()
			// Второе соединение идёт по билету.
			for i := 0; i < 2; i++ {
				raw, err := net.Dial("tcp", listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				conn, err := client.Handshake(raw)
				if err != nil {
					t.Fatal(err)
				}
				if reply := halfCloseReply(t, conn, 300_000); reply != "got 300000" {
					t.Fatalf("соединение %d: ответ %q", i, reply)
				}
			}
		})
	}
}
