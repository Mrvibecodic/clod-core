package encryption

import (
	"net"
	"testing"
	"time"
)

func TestTicketExpiresByTheWallClock(t *testing.T) {
	private, public, _, err := GenX25519("")
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer("mlkem768x25519plus.native.600s." + private)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := NewClient("mlkem768x25519plus.native.0rtt." + public)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if conn, err := listener.Accept(); err == nil {
			_, _ = server.Handshake(conn, nil)
		}
	}()
	c, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := client.Handshake(c); err != nil {
		t.Fatal(err)
	}
	if !client.Expire.After(time.Now()) || client.Expire != client.Expire.Round(0) {
		t.Fatalf("got %v", client.Expire)
	}
}
