package vision

import (
	"bytes"
	"math/rand"
	"net"
	"testing"

	N "github.com/metacubex/mihomo/common/net"
)

type recordConn struct {
	net.Conn
	bytes.Buffer
}

func (c *recordConn) Read(b []byte) (int, error)  { return c.Buffer.Read(b) }
func (c *recordConn) Write(b []byte) (int, error) { return c.Buffer.Write(b) }

func record(kind byte, n int) []byte {
	b := append([]byte{kind, 3, 3, byte(n >> 8), byte(n)}, make([]byte, n)...)
	for i := range b[5:] {
		b[5+i] = byte(rand.Int())
	}
	return b
}

// unpad returns what the padding frames carry and their last command.
func unpad(t *testing.T, b []byte) (content []byte, command byte) {
	t.Helper()
	for len(b) > 0 {
		if len(b) < 5 {
			t.Fatalf("%d bytes left of a frame", len(b))
		}
		command = b[0]
		n, padding := int(b[1])<<8|int(b[2]), int(b[3])<<8|int(b[4])
		content = append(content, b[5:5+n]...)
		b = b[5+n+padding:]
		if command != commandPaddingContinue {
			return append(content, b...), command
		}
	}
	return content, command
}

func visionOver(outer, raw net.Conn) *Conn {
	return &Conn{
		ExtendedReader:             N.NewExtendedReader(outer),
		ExtendedWriter:             N.NewExtendedWriter(outer),
		Conn:                       outer,
		netConn:                    raw,
		isTLS:                      true,
		isTLS12orAbove:             true,
		enableXTLS:                 true,
		writeFilterApplicationData: true,
	}
}

func isRecordEnd(stream []byte, at int) bool {
	pos := 0
	for pos < at {
		pos += 5 + int(stream[pos+3])<<8 + int(stream[pos+4])
	}
	return pos == at
}

// However the stream is cut into writes, the outer TLS ends with a whole record.
func TestDirectStartsAtRecordEnd(t *testing.T) {
	for round := 0; round < 60; round++ {
		var stream []byte
		for i := 0; i < 12; i++ {
			stream = append(stream, record(0x17, 1+rand.Intn(1<<14))...)
		}
		outer, raw := &recordConn{}, &recordConn{}
		vc := visionOver(outer, raw)
		for rest := stream; len(rest) > 0; {
			n := 1 + rand.Intn(20000)
			if round%3 == 0 {
				n = 1 + rand.Intn(9)
			}
			if n > len(rest) {
				n = len(rest)
			}
			if _, err := vc.Write(rest[:n]); err != nil {
				t.Fatal(err)
			}
			rest = rest[n:]
		}
		padded, command := unpad(t, outer.Bytes())
		if command != commandPaddingDirect {
			t.Fatalf("round %d: no switch to direct copy, last command %d", round, command)
		}
		if !isRecordEnd(stream, len(padded)) {
			t.Fatalf("round %d: the outer TLS holds %d bytes, which cuts a record", round, len(padded))
		}
		if got := append(padded, raw.Bytes()...); !bytes.Equal(got, stream) {
			t.Fatalf("round %d: the stream has changed", round)
		}
	}
}

// The end of the handshake stays padded even with a request behind it.
func TestHandshakeStaysPadded(t *testing.T) {
	for name, first := range map[string][]byte{
		"ChangeCipherSpec": append(record(0x14, 1), record(0x17, 53)...),
		"handshake":        append(record(0x16, 40), record(0x17, 300)...),
	} {
		t.Run(name, func(t *testing.T) {
			outer, raw := &recordConn{}, &recordConn{}
			vc := visionOver(outer, raw)
			if _, err := vc.Write(first); err != nil {
				t.Fatal(err)
			}
			if _, command := unpad(t, outer.Bytes()); command != commandPaddingContinue {
				t.Fatalf("command %d after the handshake", command)
			}
			if _, err := vc.Write(record(0x17, 200)); err != nil {
				t.Fatal(err)
			}
			if _, command := unpad(t, outer.Bytes()); command != commandPaddingDirect {
				t.Fatalf("command %d after the first request", command)
			}
			if raw.Len() != 0 {
				t.Fatalf("%d bytes went past the outer TLS", raw.Len())
			}
		})
	}
}

// Bytes that are not TLS neither break the tracker nor end the padding.
func TestRecordsOfForeignBytes(t *testing.T) {
	var tracker recordTracker
	for i := 0; i < 20000; i++ {
		b := make([]byte, rand.Intn(40))
		rand.Read(b)
		if end := tracker.advance(b); end < 0 || end > len(b) {
			t.Fatalf("end %d of %d", end, len(b))
		}
	}
	tracker = recordTracker{}
	if end := tracker.advance([]byte("GET / HTTP/1.1\r\n\r\n")); end != 0 {
		t.Fatalf("end %d in plain text", end)
	}
	if end := tracker.advance(record(0x17, 10)); end != 15 {
		t.Fatalf("end %d after plain text, want 15", end)
	}
}
