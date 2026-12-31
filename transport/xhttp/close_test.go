package xhttp

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/http2"
	"github.com/metacubex/http/http2/hpack"
)

type countingBody struct{ closed atomic.Int32 }

func (b *countingBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *countingBody) Close() error             { b.closed.Add(1); return nil }

// Соединение закрывают несколько раз: ретранслятор, трекер, срок. Тело ответа
// при этом закрывается один раз.
func TestConnClosesBodyOnce(t *testing.T) {
	body := &countingBody{}
	reader := NewWaitReadCloser()
	reader.Set(body)
	_, writer := io.Pipe()
	conn := &Conn{writer: writer, reader: reader}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = conn.Close()
		}()
	}
	wg.Wait()
	if n := body.closed.Load(); n != 1 {
		t.Fatalf("тело закрыто %d раз", n)
	}
}

// Каждое закрытие тела HTTP/2 возвращает в окно соединения всё непрочитанное.
// Лишние возвраты растили окно до 2^31-1, после чего ядро падало.
func TestAbortedDownloadReturnsWindowOnce(t *testing.T) {
	const size = 1 << 20
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	rt := NewTransport(func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	}, func(_ context.Context, c net.Conn, _ bool) (net.Conn, error) { return c, nil }, nil, []string{"h2"}, -1, 0, "", nil).(*http.Transport)
	defer rt.CloseIdleConnections()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type result struct {
		resp *http.Response
		err  error
	}
	answered := make(chan result, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/", nil)
		resp, err := rt.RoundTrip(req)
		answered <- result{resp, err}
	}()

	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	_ = server.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := io.ReadFull(server, make([]byte, len(http2.ClientPreface))); err != nil {
		t.Fatal(err)
	}
	framer := http2.NewFramer(server, server)
	_ = framer.WriteSettings()
	returned := 0
	// until читает кадры клиента до ответа на PING.
	until := func(mark byte) {
		_ = framer.WritePing(false, [8]byte{mark})
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				t.Fatal(err)
			}
			switch frame := frame.(type) {
			case *http2.WindowUpdateFrame:
				if frame.StreamID == 0 {
					returned += int(frame.Increment)
				}
			case *http2.PingFrame:
				if frame.IsAck() && frame.Data[0] == mark {
					return
				}
			}
		}
	}
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if frame.Header().Type == http2.FrameHeaders {
			break
		}
	}
	var block bytes.Buffer
	_ = hpack.NewEncoder(&block).WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	_ = framer.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block.Bytes(), EndHeaders: true})
	for sent := 0; sent < size; sent += 16 << 10 {
		_ = framer.WriteData(1, false, make([]byte, 16<<10))
	}
	until(1) // данные у клиента, ничего не прочитано
	got := <-answered
	if got.err != nil {
		t.Fatal(got.err)
	}
	returned = 0
	reader := NewWaitReadCloser()
	reader.Set(got.resp.Body)
	_, writer := io.Pipe()
	conn := &Conn{writer: writer, reader: reader, onClose: cancel}
	for i := 0; i < 8; i++ {
		_ = conn.Close()
	}
	until(2)
	if returned > size {
		t.Fatalf("клиент вернул %d байт окна за %d принятых", returned, size)
	}
}
