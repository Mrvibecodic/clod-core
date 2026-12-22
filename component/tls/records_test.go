package tls

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/tls"
)

type stoppingConn struct {
	net.Conn
	mu     sync.Mutex
	stop   bool
	writes int
}

func (c *stoppingConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	stop := c.stop
	if stop {
		c.writes++
	}
	c.mu.Unlock()
	if stop {
		return 0, io.ErrShortWrite
	}
	return c.Conn.Write(b)
}

func recordTestConn(t *testing.T, version uint16, wrap func(net.Conn) net.Conn) (*UConn, *tls.Conn) {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	deadline := time.Now().Add(20 * time.Second)
	client.SetDeadline(deadline)
	server.SetDeadline(deadline)
	srv := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{pair}, MaxVersion: version, SessionTicketsDisabled: true})
	fingerprint, _ := GetFingerprint("chrome")
	config := UConfig(&tls.Config{ServerName: "example.com", InsecureSkipVerify: true})
	config.DynamicRecordSizingDisabled = true
	conn := UClient(wrap(client), config, fingerprint)
	if NewRecordWriter(conn) != nil {
		t.Fatal("got a writer before the handshake")
	}
	done := make(chan error, 1)
	go func() { done <- srv.Handshake() }()
	if err := conn.HandshakeContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return conn, srv
}

func TestRecordWriter(t *testing.T) {
	if NewRecordWriter(nil) != nil {
		t.Fatal("got a writer")
	}
	if conn, _ := recordTestConn(t, tls.VersionTLS12, func(c net.Conn) net.Conn { return c }); NewRecordWriter(conn) != nil {
		t.Fatal("got a writer")
	}
	sent := &sentBytes{}
	conn, srv := recordTestConn(t, tls.VersionTLS13, func(c net.Conn) net.Conn { sent.Conn = c; return sent })
	received := make(chan []byte, 1)
	go func() {
		b, err := io.ReadAll(srv)
		if err != nil {
			t.Error(err)
		}
		received <- b
	}()
	w := NewRecordWriter(conn)
	if w == nil {
		t.Fatal("got no writer")
	}
	var want []byte
	var lengths []int
	start := len(sent.wire)
	for _, c := range []struct{ size, padding, record int }{
		{1, 0, 1}, {1, 1, 2}, {100, 255, 355}, {MaxRecord - 255, 255, MaxRecord}, {MaxRecord, 0, MaxRecord}, {MaxRecord, 1, MaxRecord},
	} {
		b := bytes.Repeat([]byte{byte(c.size), 0}, c.size)[:c.size]
		if n, err := w.WriteRecord(b, c.padding); n != c.size || err != nil {
			t.Fatalf("got %d, %v", n, err)
		}
		want = append(want, b...)
		lengths = append(lengths, c.record+1+16)
		if _, err := conn.Write([]byte("plain")); err != nil {
			t.Fatal(err)
		}
		want = append(want, "plain"...)
		lengths = append(lengths, 5+1+16)
	}
	if got := (*atomic.Int32)(unsafe.Add(unsafe.Pointer(w.conn), recordCalls)).Load(); got != 0 {
		t.Fatalf("got %d", got)
	}
	for b := sent.wire[start:]; len(b) > 0; {
		n := int(binary.BigEndian.Uint16(b[3:]))
		if len(lengths) == 0 || n != lengths[0] {
			t.Fatalf("got %d, want %v", n, lengths)
		}
		lengths = lengths[1:]
		b = b[5+n:]
	}
	conn.Close()
	if got := <-received; !bytes.Equal(got, want) {
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
	if _, err := w.WriteRecord([]byte("late"), 1); err != net.ErrClosed {
		t.Fatalf("got %v", err)
	}
}

func TestRecordWriterParallel(t *testing.T) {
	conn, srv := recordTestConn(t, tls.VersionTLS13, func(c net.Conn) net.Conn { return c })
	const writes, size = 300, 50
	received := make(chan int, 1)
	go func() {
		n, _ := io.Copy(io.Discard, srv)
		received <- int(n)
	}()
	w := NewRecordWriter(conn)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < writes; i++ {
			if _, err := w.WriteRecord(make([]byte, size), 1+i%255); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < writes; i++ {
			if _, err := conn.Write(make([]byte, size)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Wait()
	conn.Close()
	if got := <-received; got != 2*writes*size {
		t.Fatalf("got %d", got)
	}
}

func TestRecordWriterError(t *testing.T) {
	raw := &stoppingConn{}
	conn, _ := recordTestConn(t, tls.VersionTLS13, func(c net.Conn) net.Conn { raw.Conn = c; return raw })
	w := NewRecordWriter(conn)
	raw.mu.Lock()
	raw.stop = true
	raw.mu.Unlock()
	for i := 0; i < 2; i++ {
		if _, err := w.WriteRecord([]byte("lost"), 10); err != io.ErrShortWrite {
			t.Fatalf("got %v", err)
		}
	}
	if raw.writes != 1 {
		t.Fatalf("got %d", raw.writes)
	}
}

func TestRecordWriterClose(t *testing.T) {
	conn, _ := recordTestConn(t, tls.VersionTLS13, func(c net.Conn) net.Conn { return c })
	w := NewRecordWriter(conn)
	written := make(chan error, 1)
	go func() {
		_, err := w.WriteRecord([]byte("stuck"), 10)
		written <- err
	}()
	calls := (*atomic.Int32)(unsafe.Add(unsafe.Pointer(w.conn), recordCalls))
	for i := 0; calls.Load() == 0; i++ {
		if i > 5000 {
			t.Fatal("timeout")
		}
		time.Sleep(time.Millisecond)
	}
	closed := make(chan struct{})
	go func() {
		conn.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout")
	}
	if err := <-written; err == nil {
		t.Fatal("got no error")
	}
}
