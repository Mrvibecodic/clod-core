package tls

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/tls"
	utls "github.com/metacubex/utls"
)

type sentRecords struct {
	net.Conn
	wire []byte
}

func (c *sentRecords) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.wire = append(c.wire, b[:n]...)
	return n, err
}

func TestRealityUploadsInFullRecordsAtOnce(t *testing.T) {
	target, _ := helloTestServer(t, tls.VersionTLS13)
	config, key := realityTestConfig(t, false)
	config.SupportX25519MLKEM768 = true
	server := &utls.RealityConfig{
		Type: "tcp", Dest: target, PrivateKey: key.Bytes(),
		ServerNames: map[string]bool{realityTestServerName: true}, ShortIds: map[[8]byte]bool{config.ShortID: true},
		DialContext: new(net.Dialer).DialContext,
	}
	server.SessionTicketsDisabled = true
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	const size = 100 * 16384
	received := make(chan error, 1)
	go func() {
		accepted, err := listener.Accept()
		if err != nil {
			received <- err
			return
		}
		defer accepted.Close()
		conn, err := utls.RealityServer(context.Background(), accepted, server)
		if err == nil {
			_, err = io.CopyN(io.Discard, conn, size)
		}
		received <- err
	}()
	raw, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	raw.SetDeadline(time.Now().Add(20 * time.Second))
	sent := &sentRecords{Conn: raw}
	fingerprint, _ := GetFingerprint("chrome")
	conn, err := GetRealityConn(context.Background(), sent, fingerprint, realityTestServerName, config)
	if err != nil {
		t.Fatal(err)
	}
	start := len(sent.wire)
	if _, err := conn.Write(make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err := <-received; err != nil {
		t.Fatal(err)
	}
	for b := sent.wire[start:]; len(b) > 0; {
		n := int(binary.BigEndian.Uint16(b[3:]))
		if n != 16384+1+16 {
			t.Fatalf("a record of %d bytes", n)
		}
		b = b[5+n:]
	}
}
