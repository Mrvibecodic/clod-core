package gun

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	stdhttp "net/http"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/httputils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/metacubex/http"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

type sentFrames struct {
	net.Conn
	bytes.Buffer
}

func (c *sentFrames) Write(b []byte) (int, error) { return c.Buffer.Write(b) }
func (c *sentFrames) Read(b []byte) (int, error)  { return c.Buffer.Read(b) }

func (c *sentFrames) frames(t *testing.T) (frames []http2.Frame) {
	t.Helper()
	if got := string(c.Next(clientPrefaceLen)); got != http2.ClientPreface {
		t.Fatalf("preface %q", got)
	}
	framer := http2.NewFramer(io.Discard, bytes.NewReader(bytes.Clone(c.Bytes())))
	for {
		frame, err := framer.ReadFrame()
		if err == io.EOF {
			return frames
		}
		if err != nil {
			t.Fatal(err)
		}
		switch f := frame.(type) {
		case *http2.HeadersFrame:
			copied := *f
			frame = &copied
		case *http2.DataFrame:
			copied := *f
			frame = &copied
		}
		frames = append(frames, frame)
	}
}

func clientFrames(t *testing.T, write func(*http2.Framer)) []byte {
	t.Helper()
	var out bytes.Buffer
	out.WriteString(http2.ClientPreface)
	write(http2.NewFramer(&out, nil))
	return out.Bytes()
}

func TestFrameConnHoldsWindowUpdatesUntilAStep(t *testing.T) {
	const chunk = 8 << 10
	input := clientFrames(t, func(f *http2.Framer) {
		f.WriteSettings(http2.Setting{ID: http2.SettingEnablePush, Val: 0})
		f.WriteWindowUpdate(0, 1<<30)
		for i := 0; i < 1024; i++ {
			f.WriteWindowUpdate(0, chunk)
			f.WriteWindowUpdate(1, chunk)
		}
		f.WriteWindowUpdate(3, chunk)
		f.WriteRSTStream(3, http2.ErrCodeCancel)
		f.WriteWindowUpdate(3, streamWindowStep-1)
		f.WriteData(1, true, []byte("end"))
	})
	for _, size := range []int{1, 7, 13, 4096, len(input)} {
		sent := &sentFrames{}
		conn := newFrameConn(sent)
		for b := input; len(b) > 0; {
			n := size
			if n > len(b) {
				n = len(b)
			}
			if written, err := conn.Write(b[:n]); err != nil || written != n {
				t.Fatalf("write of %d: %d, %v", n, written, err)
			}
			b = b[n:]
		}
		updates := map[uint32][]uint32{}
		others := 0
		for _, frame := range sent.frames(t) {
			if update, ok := frame.(*http2.WindowUpdateFrame); ok {
				updates[update.StreamID] = append(updates[update.StreamID], update.Increment)
			} else {
				others++
			}
		}
		if others != 3 {
			t.Fatalf("writes of %d: %d other frames, want the settings, the reset and the data", size, others)
		}
		if got := updates[0]; len(got) != 3 || got[0] != 1<<30 || got[1] != connWindowStep || got[2] != connWindowStep {
			t.Fatalf("writes of %d: connection updates %v", size, got)
		}
		if got := updates[1]; len(got) != 1024*chunk/streamWindowStep || got[0] != streamWindowStep {
			t.Fatalf("writes of %d: %d stream updates, the first %v", size, len(got), got[0])
		}
		if got := updates[3]; len(got) != 0 {
			t.Fatalf("writes of %d: a reset stream kept its held window: %v", size, got)
		}
	}
}

func TestFrameConnBoundsHeldStreams(t *testing.T) {
	sent := &sentFrames{}
	conn := newFrameConn(sent)
	if _, err := conn.Write(clientFrames(t, func(f *http2.Framer) {
		for i := uint32(0); i < 3*maxHeldWindows; i++ {
			f.WriteWindowUpdate(2*i+1, 10)
		}
	})); err != nil {
		t.Fatal(err)
	}
	if len(conn.held) > maxHeldWindows {
		t.Fatalf("%d streams held", len(conn.held))
	}
	for _, frame := range sent.frames(t) {
		if update, ok := frame.(*http2.WindowUpdateFrame); !ok || update.Increment != 10 {
			t.Fatalf("frame %v", frame)
		}
	}
}

func TestFrameConnPadsOnlyTheFirstHeaders(t *testing.T) {
	var block bytes.Buffer
	hpack.NewEncoder(&block).WriteField(hpack.HeaderField{Name: ":path", Value: "/GunService/Tun"})
	input := clientFrames(t, func(f *http2.Framer) {
		for _, stream := range []uint32{1, 3} {
			f.WriteHeaders(http2.HeadersFrameParam{StreamID: stream, BlockFragment: block.Bytes(), EndHeaders: true})
			f.WriteData(stream, false, []byte("payload"))
		}
	})
	for _, size := range []int{1, 30, len(input)} {
		sent := &sentFrames{}
		conn := newFrameConn(sent)
		for b := input; len(b) > 0; {
			n := size
			if n > len(b) {
				n = len(b)
			}
			if _, err := conn.Write(b[:n]); err != nil {
				t.Fatal(err)
			}
			b = b[n:]
		}
		frames := sent.frames(t)
		if len(frames) != 4 {
			t.Fatalf("%d frames", len(frames))
		}
		first, second := frames[0].(*http2.HeadersFrame), frames[2].(*http2.HeadersFrame)
		pad := int(first.Length) - 1 - block.Len()
		if !first.Flags.Has(http2.FlagHeadersPadded) || !first.HeadersEnded() || pad < minHeadersPadding || pad > maxHeadersPadding {
			t.Fatalf("first headers %v, padding %d", first, pad)
		}
		if second.Flags.Has(http2.FlagHeadersPadded) || int(second.Length) != block.Len() {
			t.Fatalf("second headers %v", second)
		}
	}
}

type countingConn struct {
	net.Conn
	writes *[]byte
}

func (c countingConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	*c.writes = append(*c.writes, b[:n]...)
	return n, err
}

func TestDownloadBeyondTheWindowsNeverStalls(t *testing.T) {
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const message, messages = 1000, 20000
	received := make(chan stdhttp.Header, 1)
	srv := &stdhttp.Server{
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}},
		Handler: stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			received <- r.Header.Clone()
			frame := make([]byte, 8+message)
			binary.BigEndian.PutUint32(frame[1:], 3+message)
			frame[5] = 0x0A
			binary.PutUvarint(frame[6:], message)
			for i := 0; i < messages; i++ {
				if _, err := w.Write(frame); err != nil {
					return
				}
			}
		}),
	}
	go srv.ServeTLS(ln, "", "")
	defer srv.Close()

	var wire []byte
	tr := NewTransport(func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		return countingConn{conn, &wire}, err
	}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
	defer tr.Close()

	conn, err := tr.Dial()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := io.CopyN(io.Discard, conn, message*messages)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the download stalled")
	}
	header := <-received
	if len(header) != 2 || header.Get("Content-Type") != "application/grpc" || header.Get("User-Agent") == "" {
		t.Fatalf("the server sees headers %v", header)
	}
	conn.Close()
	tr.Close()
	records := 0
	for b := wire; len(b) >= 5; {
		n := 5 + int(binary.BigEndian.Uint16(b[3:]))
		if n > len(b) {
			break
		}
		records++
		b = b[n:]
	}
	if limit := 2*message*messages/streamWindowStep + 20; records > limit {
		t.Fatalf("%d records sent while downloading, want at most %d", records, limit)
	}
}

func TestFrameConnLong(t *testing.T) {
	block := make([]byte, 16384)
	sent := &sentFrames{}
	if _, err := newFrameConn(sent).Write(clientFrames(t, func(f *http2.Framer) {
		f.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block, EndHeaders: true})
	})); err != nil {
		t.Fatal(err)
	}
	if frame := sent.frames(t)[0].(*http2.HeadersFrame); int(frame.Length) != len(block) || frame.Flags.Has(http2.FlagHeadersPadded) {
		t.Fatalf("got %v", frame)
	}
}

type stuckConn struct {
	net.Conn
	closed chan struct{}
	once   sync.Once
}

func (c *stuckConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

type stuckTLSConn struct {
	*stuckConn
	raw *stuckConn
}

func (c *stuckTLSConn) NetConn() net.Conn { return c.raw }

func (c *stuckTLSConn) Close() error {
	<-c.raw.closed
	return nil
}

func TestFrameConnClose(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	go io.Copy(io.Discard, server)
	raw := &stuckConn{Conn: client, closed: make(chan struct{})}
	transport := &http.Transport{
		DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
			return newFrameConn(&stuckTLSConn{raw, raw}), nil
		},
		Protocols: new(http.Protocols),
	}
	transport.Protocols.SetUnencryptedHTTP2(true)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.com/", nil)
	if err != nil {
		t.Fatal(err)
	}
	transport.RoundTrip(request)
	go httputils.CloseTransport(transport)
	select {
	case <-raw.closed:
	case <-time.After(5 * time.Second):
		raw.Close()
		t.Fatal("timeout")
	}
}
