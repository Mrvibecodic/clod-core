package gun

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	stdhttp "net/http"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/httputils"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"
	tlsC "github.com/metacubex/mihomo/component/tls"
	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/metacubex/http"
	"github.com/metacubex/sing/common/bufio"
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

func TestFrameConn(t *testing.T) {
	const chunk = 16 << 10
	steps := stepsOf("")
	input := clientFrames(t, func(f *http2.Framer) {
		f.WriteSettings(http2.Setting{ID: http2.SettingEnablePush, Val: 0})
		f.WriteWindowUpdate(0, 1<<30)
		for i := 0; i < 1024; i++ {
			f.WriteWindowUpdate(0, chunk)
			f.WriteWindowUpdate(1, chunk)
		}
		f.WriteWindowUpdate(3, chunk)
		f.WriteRSTStream(3, http2.ErrCodeCancel)
		f.WriteWindowUpdate(3, steps.stream-1)
		f.WriteData(1, true, []byte("end"))
	})
	for _, size := range []int{1, 7, 13, 4096, len(input)} {
		sent := &sentFrames{}
		conn := newFrameConn(sent, "", nil)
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
			t.Fatalf("size %d: got %d", size, others)
		}
		if got := updates[0]; len(got) != 3 || got[0] != 1<<30 || got[1] != steps.conn || got[2] != steps.conn {
			t.Fatalf("size %d: got %v", size, got)
		}
		if got := updates[1]; len(got) != 1024*chunk/int(steps.stream) || got[0] != steps.stream {
			t.Fatalf("size %d: got %d, %v", size, len(got), got[0])
		}
		if got := updates[3]; len(got) != 0 {
			t.Fatalf("size %d: got %v", size, got)
		}
	}
}

func TestFrameConnStreams(t *testing.T) {
	sent := &sentFrames{}
	conn := newFrameConn(sent, "", nil)
	if _, err := conn.Write(clientFrames(t, func(f *http2.Framer) {
		for i := uint32(0); i < 3*maxHeldWindows; i++ {
			f.WriteWindowUpdate(2*i+1, 10)
		}
	})); err != nil {
		t.Fatal(err)
	}
	if len(conn.held) > maxHeldWindows {
		t.Fatalf("got %d", len(conn.held))
	}
	for _, frame := range sent.frames(t) {
		if update, ok := frame.(*http2.WindowUpdateFrame); !ok || update.Increment != 10 {
			t.Fatalf("got %v", frame)
		}
	}
}

func TestFrameConnRequests(t *testing.T) {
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
		conn := newFrameConn(sent, "", nil)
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
			t.Fatalf("got %d", len(frames))
		}
		for i, least := range []int{minFirstPadding, minHeadersPadding} {
			headers := frames[2*i].(*http2.HeadersFrame)
			pad := int(headers.Length) - 1 - block.Len()
			if !headers.Flags.Has(http2.FlagHeadersPadded) || !headers.HeadersEnded() || pad < least || pad > maxHeadersPadding {
				t.Fatalf("size %d, %d: got %v, %d", size, i, headers, pad)
			}
		}
	}
}

type sentWire struct {
	mu sync.Mutex
	b  []byte
}

func (w *sentWire) bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return bytes.Clone(w.b)
}

type countingConn struct {
	net.Conn
	wire *sentWire
}

func (c countingConn) Write(b []byte) (int, error) {
	c.wire.mu.Lock()
	c.wire.b = append(c.wire.b, b...)
	c.wire.mu.Unlock()
	return c.Conn.Write(b)
}

func TestTransportDownload(t *testing.T) {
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

	var wire sentWire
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
		t.Fatal("timeout")
	}
	header := <-received
	if len(header) != 2 || header.Get("Content-Type") != "application/grpc" || header.Get("User-Agent") == "" {
		t.Fatalf("got %v", header)
	}
	conn.Close()
	tr.Close()
	records := 0
	for b := wire.bytes(); len(b) >= 5; {
		n := 5 + int(binary.BigEndian.Uint16(b[3:]))
		if n > len(b) {
			break
		}
		records++
		b = b[n:]
	}
	if limit := 20; records > limit {
		t.Fatalf("got %d, limit %d", records, limit)
	}
}

func TestFrameConnLong(t *testing.T) {
	block := make([]byte, 16384)
	sent := &sentFrames{}
	if _, err := newFrameConn(sent, "", nil).Write(clientFrames(t, func(f *http2.Framer) {
		f.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block, EndHeaders: true})
	})); err != nil {
		t.Fatal(err)
	}
	if frame := sent.frames(t)[0].(*http2.HeadersFrame); int(frame.Length) != len(block) || frame.Flags.Has(http2.FlagHeadersPadded) {
		t.Fatalf("got %v", frame)
	}
}

func TestFrameConnShort(t *testing.T) {
	conn := newFrameConn(&sentFrames{}, "", nil)
	write := func(b []byte, want bool) {
		t.Helper()
		conn.pad = false
		conn.out = conn.out[:0]
		copy(conn.head[:], b)
		conn.filled = frameHeaderLen
		conn.frame()
		conn.skip = 0
		if conn.pad != want {
			t.Fatalf("%x: got %v", b, conn.pad)
		}
	}
	data := func(length int, flags byte, stream uint32) []byte {
		b := binary.BigEndian.AppendUint32([]byte{0, 0, 0, frameData, flags}, stream)
		putFrameLength(b, length)
		return b
	}
	write(data(0, 0, 1), false)
	write(data(16375, 0, 1), false)
	for i := 0; i < paddedRecords; i++ {
		write(data(100, 0, 1), true)
	}
	write(data(100, 0, 1), false)
	write(data(100, 0, 3), true)
	write(data(100, flagEndStream, 3), true)
	if _, ok := conn.short[3]; ok {
		t.Fatal("got 3")
	}
	write([]byte{0, 0, 4, frameRSTStream, 0, 0, 0, 0, 1}, false)
	if len(conn.short) != 0 {
		t.Fatalf("got %v", conn.short)
	}
	for i := uint32(0); i < 3*maxHeldWindows; i++ {
		write(data(100, 0, 2*i+1), true)
	}
	if len(conn.short) > maxHeldWindows {
		t.Fatalf("got %d", len(conn.short))
	}
}

func startServer(t *testing.T, handler stdhttp.HandlerFunc) string {
	t.Helper()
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
	srv := &stdhttp.Server{
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}},
		Handler:   handler,
	}
	go srv.ServeTLS(ln, "", "")
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String()
}

func recordLengths(wire []byte) (lengths []int) {
	for b := wire; len(b) >= 5; {
		n := 5 + int(binary.BigEndian.Uint16(b[3:]))
		if n > len(b) {
			break
		}
		lengths = append(lengths, n)
		b = b[n:]
	}
	return lengths
}

func startTransport(t *testing.T, fingerprint string, size int64, wire *sentWire) (conn net.Conn, finish func()) {
	t.Helper()
	received := make(chan error, 1)
	addr := startServer(t, func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		_, err := io.CopyN(io.Discard, r.Body, size)
		received <- err
		io.Copy(io.Discard, r.Body)
	})
	tr := NewTransport(func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		return countingConn{conn, wire}, err
	}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, ClientFingerprint: fingerprint, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
	conn, err := tr.Dial()
	if err != nil {
		t.Fatal(err)
	}
	return conn, func() {
		t.Helper()
		select {
		case err := <-received:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("timeout")
		}
		conn.Close()
		tr.Close()
	}
}

const chromeHunk = tlsC.MaxRecord - frameHeaderLen - hunkHeaderLen

type headroomReader struct{ io.Reader }

func (headroomReader) FrontHeadroom() int { return 16 }

func TestTransportUpload(t *testing.T) {
	const size = 8 << 20
	for _, test := range []struct {
		name   string
		limit  int
		upload func(net.Conn, io.Reader) error
	}{
		{"copy", size/chromeHunk*5/4 + 40, func(conn net.Conn, r io.Reader) error {
			_, err := bufio.Copy(N.NewExtendedConn(conn), r)
			return err
		}},
		{"headroom", size/chromeHunk*9/4 + 40, func(conn net.Conn, r io.Reader) error {
			_, err := bufio.Copy(N.NewExtendedConn(conn), headroomReader{r})
			return err
		}},
		{"write", size/chromeHunk*5/4 + 40, func(conn net.Conn, r io.Reader) error {
			b, err := io.ReadAll(r)
			if err != nil {
				return err
			}
			n, err := conn.Write(b)
			if n != size {
				t.Errorf("got %d", n)
			}
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var wire sentWire
			conn, finish := startTransport(t, "chrome", size, &wire)
			if err := test.upload(conn, io.LimitReader(rand.Reader, size)); err != nil {
				t.Fatal(err)
			}
			finish()
			if records := len(recordLengths(wire.bytes())); records > test.limit {
				t.Fatalf("got %d, limit %d", records, test.limit)
			}
		})
	}
}

// Firefox кладёт в запись кадр DATA на 16000 байт, Chrome заполняет её.
func TestUploadRecordsOfTheBrowser(t *testing.T) {
	const size = 4 << 20
	for fingerprint, want := range map[string]int{"chrome": tlsC.MaxRecord, "firefox": 16000 + frameHeaderLen} {
		t.Run(fingerprint, func(t *testing.T) {
			var wire sentWire
			conn, finish := startTransport(t, fingerprint, size, &wire)
			if _, err := bufio.Copy(N.NewExtendedConn(conn), io.LimitReader(rand.Reader, size)); err != nil {
				t.Fatal(err)
			}
			finish()
			full := 0
			for _, n := range recordLengths(wire.bytes()) {
				switch n -= 5 + 1 + 16; {
				case n > want:
					t.Fatalf("got a record of %d", n)
				case n == want:
					full++
				}
			}
			if full < size/want*3/4 {
				t.Fatalf("got %d records of %d", full, want)
			}
		})
	}
}

func TestTransportShort(t *testing.T) {
	const size, writes = 100, 4 * paddedRecords
	const least = 5 + 9 + 5 + 1 + 1 + size + 1 + 16
	var wire sentWire
	conn, finish := startTransport(t, "chrome", writes*(size+7), &wire)
	for i := 0; i < writes; i++ {
		if _, err := conn.Write(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
	}
	finish()
	same, longer := 0, 0
	for _, n := range recordLengths(wire.bytes()) {
		if n == least {
			same++
		} else if n > least && n <= least+maxRecordPadding {
			longer++
		}
	}
	if same < writes-paddedRecords || same > writes-1 || longer == 0 {
		t.Fatalf("got %d and %d", same, longer)
	}
}

func TestWriterMTU(t *testing.T) {
	if got := (&Conn{}).WriterMTU(); got != 0 {
		t.Fatalf("got %d", got)
	}
	for _, want := range []int{0, 15000} {
		tr := NewTransport(func(context.Context, string, string) (net.Conn, error) { return nil, io.EOF }, nil, &Config{WriterMTU: want})
		conn, err := tr.Dial()
		if err != nil {
			t.Fatal(err)
		}
		if want == 0 {
			want = chromeHunk
		}
		if got := conn.(*Conn).WriterMTU(); got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
		conn.Close()
		tr.Close()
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
			return newFrameConn(&stuckTLSConn{raw, raw}, "", nil), nil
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

func TestWindowConn(t *testing.T) {
	const window = 64 << 10
	input := clientFrames(t, func(f *http2.Framer) {
		f.WriteSettings(http2.Setting{ID: http2.SettingEnablePush, Val: 0})
		f.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: []byte("header"), EndHeaders: true})
		f.WriteData(1, false, []byte("body"))
		for i := 0; i < 16; i++ {
			f.WriteWindowUpdate(1, 1<<10)
		}
	})
	for _, size := range []int{1, 13, len(input)} {
		sent := &sentFrames{}
		conn := NewWindowConn(sent, window, "", nil)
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
		var updates []uint32
		for _, frame := range sent.frames(t) {
			switch f := frame.(type) {
			case *http2.WindowUpdateFrame:
				updates = append(updates, f.Increment)
			case *http2.HeadersFrame:
				if f.Length != 6 || f.Flags.Has(http2.FlagHeadersPadded) {
					t.Fatalf("size %d: got %v", size, f)
				}
			}
		}
		if len(updates) != 4 || updates[0] != window/16 {
			t.Fatalf("size %d: got %v", size, updates)
		}
	}
}
