//go:build go1.25

package gun

import (
	"context"
	"io"
	"maps"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	tlsC "github.com/metacubex/mihomo/component/tls"
	"github.com/metacubex/mihomo/transport/vmess"

	"golang.org/x/net/http2"
)

// writes хранит каждую запись отдельно: одна запись — одна запись TLS.
type writes struct {
	net.Conn
	all    [][]byte
	read   chan struct{}
	closed atomic.Bool
}

func (c *writes) Write(b []byte) (int, error) {
	c.all = append(c.all, slices.Clone(b))
	return len(b), nil
}

func (c *writes) Read(b []byte) (int, error) {
	if _, ok := <-c.read; !ok {
		return 0, io.EOF
	}
	return 1, nil
}

func (c *writes) Close() error {
	c.closed.Store(true)
	return nil
}

func (c *writes) take() (types []http2.FrameType) {
	for _, b := range c.all {
		types = append(types, http2.FrameType(b[3]))
	}
	c.all = nil
	return
}

func opened(t *testing.T, window int, browser string, onSilent func()) (*writes, net.Conn, *http2.Framer) {
	t.Helper()
	raw := &writes{read: make(chan struct{})}
	conn := NewWindowConn(raw, window, browser, onSilent)
	if _, err := conn.Write(clientFrames(t, func(f *http2.Framer) {
		f.WriteSettings()
		f.WriteWindowUpdate(0, 1<<30)
	})); err != nil {
		t.Fatal(err)
	}
	if len(raw.all) != 1 {
		t.Fatalf("opening went out in %d records", len(raw.all))
	}
	raw.all = nil
	return raw, conn, http2.NewFramer(conn, nil)
}

func headers(f *http2.Framer, stream uint32, end bool) {
	f.WriteHeaders(http2.HeadersFrameParam{StreamID: stream, BlockFragment: []byte("header"), EndHeaders: end})
}

// Столько подтверждений браузеры шлют за загрузку 20 МБ.
func TestUpdatesOfADownload(t *testing.T) {
	const size, chunk = 20 << 20, 16 << 10
	for browser, want := range map[string]int{tlsC.Chrome: 6 + 2, tlsC.Firefox: 5 + 5, tlsC.Safari: 41 + 4} {
		raw, _, f := opened(t, 0, browser, func() {})
		for range size / chunk {
			f.WriteWindowUpdate(0, chunk)
			f.WriteWindowUpdate(1, chunk)
		}
		if got := len(raw.all); got < want-1 || got > want {
			t.Errorf("%s: got %d records, want %d", browser, got, want)
		}
	}
}

func TestEdgeIsLikeChrome(t *testing.T) {
	if stepsOf(tlsC.Edge) != stepsOf(tlsC.Chrome) || DefaultWindow(tlsC.Edge) != DefaultWindow(tlsC.Chrome) || MaxData(tlsC.Edge) != MaxData(tlsC.Chrome) {
		t.Fatal("not like Chrome")
	}
}

func TestServerKeepsAWindowWhileTheUpdateIsHeld(t *testing.T) {
	for _, browser := range []string{tlsC.Chrome, tlsC.Firefox, tlsC.Safari} {
		if left := DefaultWindow(browser) - int(stepsOf(browser).stream); left < 3<<20 {
			t.Errorf("%s: %d left", browser, left)
		}
	}
}

func TestUpdatesGoOutApart(t *testing.T) {
	for _, browser := range []string{tlsC.Chrome, tlsC.Firefox} {
		steps := stepsOf(browser)
		raw, conn, _ := opened(t, 0, browser, func() {})
		both := clientFrames(t, func(f *http2.Framer) {
			f.WriteWindowUpdate(0, steps.conn)
			f.WriteWindowUpdate(1, steps.stream)
		})[clientPrefaceLen:]
		conn.Write(both)
		if len(raw.all) != 2 || len(raw.all[0]) != windowUpdateLen || len(raw.all[1]) != windowUpdateLen {
			t.Fatalf("%s: got %v", browser, raw.all)
		}
	}
}

func TestLateUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for browser, want := range map[string]int{tlsC.Chrome: 1, tlsC.Firefox: 0} {
			raw, _, f := opened(t, 0, browser, func() {})
			f.WriteWindowUpdate(1, 5000)
			time.Sleep(4 * time.Second)
			f.WriteWindowUpdate(1, 5000)
			if len(raw.all) != 0 {
				t.Fatalf("%s: early: %v", browser, raw.all)
			}
			time.Sleep(time.Second)
			f.WriteWindowUpdate(1, 5000)
			f.WriteWindowUpdate(1, 5000)
			if len(raw.all) != want {
				t.Fatalf("%s: got %v", browser, raw.all)
			}
		}
	})
}

func TestPingGoesWithARequestAfterSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, conn, f := opened(t, 0, tlsC.Chrome, func() {})
		check := func(when string, want ...http2.FrameType) {
			t.Helper()
			if got := raw.take(); !slices.Equal(got, want) {
				t.Fatalf("%s: got %v, want %v", when, got, want)
			}
		}
		read := func() {
			go func() { raw.read <- struct{}{} }()
			conn.Read(make([]byte, 1))
		}

		time.Sleep(time.Hour)
		check("silence")
		f.WriteWindowUpdate(0, 1<<30)
		check("not a request", http2.FrameWindowUpdate)
		headers(f, 1, true)
		check("request", http2.FrameHeaders, http2.FramePing)
		headers(f, 3, true)
		check("PING is on its way", http2.FrameHeaders)
		read()
		time.Sleep(9 * time.Second)
		headers(f, 5, true)
		check("read lately", http2.FrameHeaders)
		time.Sleep(20 * time.Second)
		f.WriteData(5, false, nil)
		check("empty body", http2.FrameData)
		f.WriteData(5, false, []byte("body"))
		check("body", http2.FramePing, http2.FrameData)
		read()
		time.Sleep(20 * time.Second)
		headers(f, 7, false)
		check("unfinished headers", http2.FrameHeaders)
		f.WriteContinuation(7, true, []byte("rest"))
		check("rest of the headers", http2.FrameContinuation)
		if raw.closed.Load() {
			t.Fatal("closed a connection that answers")
		}
	})
}

func TestPingInsideASplitFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, conn, _ := opened(t, 0, tlsC.Chrome, func() {})
		time.Sleep(time.Minute)
		frame := clientFrames(t, func(f *http2.Framer) { headers(f, 1, true) })[clientPrefaceLen:]
		conn.Write(frame[:4])
		conn.Write(frame[4:11])
		if got := raw.take(); !slices.Equal(got, []http2.FrameType{http2.FrameHeaders}) {
			t.Fatalf("got %v", got)
		}
		conn.Write(frame[11:])
		if len(raw.all) != 2 || http2.FrameType(raw.all[1][3]) != http2.FramePing {
			t.Fatalf("got %v", raw.all)
		}
	})
}

func TestLostPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := func(when time.Duration) { time.Sleep(when - time.Since(start)); synctest.Wait() }
		var silent atomic.Int32
		raw, _, f := opened(t, 0, tlsC.Chrome, func() { silent.Add(1) })
		at(11 * time.Second)
		headers(f, 1, true)
		at(25 * time.Second)
		f.WriteData(1, false, []byte("body"))
		if silent.Load() != 0 {
			t.Fatal("given up too early")
		}
		at(11*time.Second + silentTimeout + 2*silenceStep)
		if silent.Load() == 0 {
			t.Fatal("new requests still go over a silent connection")
		}
		at(quietBeforeClose - time.Second)
		if raw.closed.Load() {
			t.Fatal("started requests are cut too early")
		}
		at(quietBeforeClose + silenceStep)
		if !raw.closed.Load() {
			t.Fatal("dead connection stays open")
		}
	})
}

func TestLostPingAfterALongSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, _, f := opened(t, 0, tlsC.Chrome, func() {})
		time.Sleep(time.Hour)
		headers(f, 1, true)
		time.Sleep(silentTimeout - time.Second)
		if raw.closed.Load() {
			t.Fatal("closed too early")
		}
		time.Sleep(time.Second + 2*silenceStep)
		if !raw.closed.Load() {
			t.Fatal("dead connection stays open")
		}
	})
}

type stuckWrites struct {
	writes
	stuck  atomic.Bool
	broken chan struct{}
}

func (c *stuckWrites) Write(b []byte) (int, error) {
	if c.stuck.Load() {
		<-c.broken
		return 0, io.ErrClosedPipe
	}
	return c.writes.Write(b)
}

func (c *stuckWrites) Close() error {
	close(c.broken)
	return c.writes.Close()
}

// Запись зависла раньше, чем прошло время до PING.
func TestStuckWriteClosesTheConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := &stuckWrites{broken: make(chan struct{})}
		var silent atomic.Int32
		conn := NewWindowConn(raw, 0, tlsC.Chrome, func() { silent.Add(1) })
		opening := clientFrames(t, func(f *http2.Framer) { f.WriteSettings() })
		conn.Write(opening)
		time.Sleep(3 * time.Second)
		raw.stuck.Store(true)
		start := time.Now()
		if err := http2.NewFramer(conn, nil).WriteData(1, false, []byte("body")); err == nil {
			t.Fatal("no error")
		}
		if took := time.Since(start); took > quietBeforeClose+silenceStep || took < 50*time.Second || silent.Load() == 0 {
			t.Fatalf("took %v, told %d times", took, silent.Load())
		}
	})
}

// Долгая отдача, которую сервер подтверждает, не обрывается.
func TestSlowWriteWithAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := &stuckWrites{broken: make(chan struct{})}
		raw.read = make(chan struct{})
		conn := NewWindowConn(raw, 0, tlsC.Chrome, func() { t.Error("told of silence") })
		conn.Write(clientFrames(t, func(f *http2.Framer) { f.WriteSettings() }))
		raw.stuck.Store(true)
		go http2.NewFramer(conn, nil).WriteData(1, false, []byte("body"))
		go func() {
			for {
				if _, err := conn.Read(make([]byte, 1)); err != nil {
					return
				}
			}
		}()
		for range 100 {
			time.Sleep(10 * time.Second)
			raw.read <- struct{}{}
		}
		if raw.closed.Load() {
			t.Fatal("closed a connection that answers")
		}
		close(raw.read)
		raw.Close()
	})
}

func TestNothingIsToldOfAClosedConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, conn, f := opened(t, 0, tlsC.Chrome, func() { t.Error("told of a closed connection") })
		time.Sleep(11 * time.Second)
		headers(f, 1, true)
		time.Sleep(time.Second)
		conn.Close()
		time.Sleep(time.Hour)
	})
}

func TestAnswerAfterALostPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, conn, f := opened(t, 0, tlsC.Chrome, func() {})
		time.Sleep(11 * time.Second)
		headers(f, 1, true)
		time.Sleep(20 * time.Second)
		go func() { raw.read <- struct{}{} }()
		conn.Read(make([]byte, 1))
		time.Sleep(time.Hour)
		if raw.closed.Load() {
			t.Fatal("closed a connection that came back")
		}
		raw.take()
		headers(f, 3, true)
		if got := raw.take(); !slices.Contains(got, http2.FramePing) {
			t.Fatalf("no more pings: %v", got)
		}
	})
}

func TestNoPings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, _, f := opened(t, 0, tlsC.Chrome, nil)
		time.Sleep(time.Hour)
		headers(f, 1, true)
		f.WriteData(1, true, []byte("body"))
		if got := raw.take(); slices.Contains(got, http2.FramePing) {
			t.Fatalf("got %v", got)
		}
	})
}

// Отданное вместе с удержанным равно тому, что подтвердила библиотека.
func TestNoWindowIsLost(t *testing.T) {
	sent := &sentFrames{}
	conn := NewWindowConn(sent, 0, tlsC.Chrome, nil)
	want := map[uint32]uint32{}
	conn.Write(clientFrames(t, func(f *http2.Framer) {
		for i := range uint32(3 * maxHeldWindows) {
			for _, stream := range []uint32{0, 2*i + 1, 1} {
				f.WriteWindowUpdate(stream, 5000+i)
				want[stream] += 5000 + i
			}
		}
	}))
	got := map[uint32]uint32{}
	for _, frame := range sent.frames(t) {
		update := frame.(*http2.WindowUpdateFrame)
		got[update.StreamID] += update.Increment
	}
	for stream, held := range conn.(*frameConn).held {
		got[stream] += held.bytes
	}
	if !maps.Equal(got, want) {
		t.Fatal("part of the window is gone")
	}
}

func TestPingBetweenFramesOfOneWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sent := &sentFrames{}
		conn := NewWindowConn(sent, 0, tlsC.Chrome, func() {})
		conn.Write([]byte(http2.ClientPreface))
		time.Sleep(time.Minute)
		conn.Write(clientFrames(t, func(f *http2.Framer) {
			headers(f, 1, false)
			f.WriteContinuation(1, true, []byte("rest"))
			f.WriteData(1, true, []byte("body"))
		})[clientPrefaceLen:])
		conn.(*frameConn).closed.Store(true)
		var got []http2.FrameType
		for _, frame := range sent.frames(t) {
			got = append(got, frame.Header().Type)
		}
		if want := []http2.FrameType{http2.FrameHeaders, http2.FrameContinuation, http2.FramePing, http2.FrameData}; !slices.Equal(got, want) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestTransportTakesTheBrowserOfTheNode(t *testing.T) {
	tr := NewTransport(nil, &vmess.TLSConfig{ClientFingerprint: "firefox"}, &Config{})
	defer tr.Close()
	if got := tr.transport.HTTP2.MaxReceiveBufferPerStream; got != DefaultWindow(tlsC.Firefox) {
		t.Fatalf("got %d", got)
	}
}

// opening — первые кадры сервера, кроме gRPC-Go все объявляют кадры больше 16384.
func opening(t *testing.T, frameSize uint32) []byte {
	return clientFrames(t, func(f *http2.Framer) {
		f.WriteSettings(http2.Setting{ID: http2.SettingMaxConcurrentStreams, Val: 250}, http2.Setting{ID: http2.SettingMaxFrameSize, Val: frameSize})
		f.WriteSettingsAck()
		f.WriteData(1, false, []byte("answer"))
	})[clientPrefaceLen:]
}

func TestPingsAreFreeUnlessTheServerCountsThem(t *testing.T) {
	for frameSize, want := range map[uint32]int{16384: 2, 1 << 20: 10} {
		synctest.Test(t, func(t *testing.T) {
			raw := &serverSays{b: opening(t, frameSize)}
			conn := newFrameConn(raw, tlsC.Chrome, func() { t.Error("told of silence") })
			defer conn.Close()
			conn.Write([]byte(http2.ClientPreface))
			for len(raw.b) > 0 {
				conn.Read(make([]byte, 7))
			}
			f := http2.NewFramer(conn, nil)
			pings := 0
			for i := range uint32(10) {
				time.Sleep(time.Minute)
				headers(f, 2*i+3, true)
				if slices.Contains(raw.take(), http2.FramePing) {
					pings++
				}
				raw.b = clientFrames(t, func(f *http2.Framer) { f.WritePing(true, [8]byte{}) })[clientPrefaceLen:]
				conn.Read(make([]byte, 100))
			}
			if pings != want {
				t.Fatalf("frames of %d: %d pings in 10 minutes, want %d", frameSize, pings, want)
			}
		})
	}
}

func firefoxConn(t *testing.T) (conn *frameConn, raw *serverSays, f *http2.Framer, silent *atomic.Int32) {
	silent = new(atomic.Int32)
	raw = &serverSays{b: opening(t, 1<<20)}
	conn = newFrameConn(raw, tlsC.Firefox, func() { silent.Add(1) })
	t.Cleanup(func() { conn.Close() })
	conn.Write([]byte(http2.ClientPreface))
	conn.Read(make([]byte, 100))
	return conn, raw, http2.NewFramer(conn, nil), silent
}

// pingsOf считает PING: по таймеру их пишет другая горутина.
func pingsOf(conn *frameConn, raw *serverSays) (n int) {
	synctest.Wait()
	conn.mu.Lock()
	defer conn.mu.Unlock()
	for _, frame := range raw.take() {
		if frame == http2.FramePing {
			n++
		}
	}
	return n
}

func answers(t *testing.T, conn net.Conn, raw *serverSays, write func(*http2.Framer)) {
	raw.b = clientFrames(t, write)[clientPrefaceLen:]
	conn.Read(make([]byte, 100))
}

func pong(f *http2.Framer) { f.WritePing(true, [8]byte{}) }

func data(f *http2.Framer) { f.WriteData(1, false, []byte("answer")) }

func TestFirefoxPingsOnTimeOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, raw, f, silent := firefoxConn(t)
		pingsOf(conn, raw)
		for range 10 {
			time.Sleep(59 * time.Second)
			if got := pingsOf(conn, raw); got != 1 {
				t.Fatalf("%d pings in a minute of silence", got)
			}
			answers(t, conn, raw, pong)
		}
		for i := range uint32(10) {
			time.Sleep(30 * time.Second)
			headers(f, 2*i+1, true)
			time.Sleep(time.Second)
			answers(t, conn, raw, data)
		}
		if got := pingsOf(conn, raw); got != 0 || silent.Load() != 0 {
			t.Fatalf("%d pings while the server answers, told of silence %d times", got, silent.Load())
		}
	})
}

func TestFirefoxLeavesASilentConnection(t *testing.T) {
	for name, quiet := range map[string]func(*frameConn){
		"working":     func(*frameConn) { time.Sleep(20 * time.Second) },
		"after sleep": func(c *frameConn) { c.lastRead.Add(-int64(10 * time.Minute)) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, _, f, silent := firefoxConn(t)
				quiet(conn)
				headers(f, 1, true)
				time.Sleep(firefoxPatience + silentTimeout - time.Second)
				synctest.Wait()
				if silent.Load() != 0 {
					t.Fatal("given up too early")
				}
				time.Sleep(2 * silenceStep)
				synctest.Wait()
				if silent.Load() == 0 {
					t.Fatal("new requests still go over a silent connection")
				}
			})
		})
	}
}

// Сервер жив, но на запрос отвечает долго.
func TestFirefoxWaitsForASlowAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, raw, f, silent := firefoxConn(t)
		time.Sleep(time.Second)
		headers(f, 3, true)
		time.Sleep(firefoxPatience + time.Second)
		answers(t, conn, raw, pong)
		time.Sleep(50 * time.Second)
		if got := pingsOf(conn, raw); got != 1 || silent.Load() != 0 {
			t.Fatalf("%d pings, told of silence %d times", got, silent.Load())
		}
	})
}

func TestFirefoxPingsOfXHTTP(t *testing.T) {
	for _, checked := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			var onSilent func()
			if checked {
				onSilent = func() {}
			}
			raw, conn, f := opened(t, 0, tlsC.Firefox, onSilent)
			defer conn.Close()
			sent := func() []http2.FrameType {
				synctest.Wait()
				mu := &conn.(*frameConn).mu
				mu.Lock()
				defer mu.Unlock()
				return raw.take()
			}
			time.Sleep(20 * time.Second)
			headers(f, 1, true)
			if got := sent(); !slices.Equal(got, []http2.FrameType{http2.FrameHeaders}) {
				t.Fatalf("request after silence: %v", got)
			}
			time.Sleep(firefoxPatience + time.Second)
			if got := sent(); slices.Contains(got, http2.FramePing) != checked {
				t.Fatalf("no answer to the request, checked %v: %v", checked, got)
			}
			go func() { raw.read <- struct{}{} }()
			conn.Read(make([]byte, 1))
			time.Sleep(firefoxPing + 5*time.Second)
			if got := sent(); slices.Contains(got, http2.FramePing) != checked {
				t.Fatalf("a minute of silence, checked %v: %v", checked, got)
			}
		})
	}
}

// Ответ на первый запрос не отменяет проверку второго.
func TestFirefoxChecksTheLastRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, raw, f, silent := firefoxConn(t)
		time.Sleep(time.Second)
		headers(f, 1, true)
		time.Sleep(time.Second)
		headers(f, 3, true)
		answers(t, conn, raw, data)
		time.Sleep(time.Second)
		headers(f, 5, true)
		time.Sleep(2*firefoxPatience + silentTimeout + silenceStep)
		synctest.Wait()
		if silent.Load() == 0 {
			t.Fatal("new requests still go over a silent connection")
		}
	})
}

func TestIdleConnectionIsClosedAsInFirefox(t *testing.T) {
	for browser, want := range map[string]bool{"chrome": false, "firefox": true} {
		synctest.Test(t, func(t *testing.T) {
			ln := make(pipeListener)
			serveEcho(t, ln)
			var raw *quietConn
			client := NewClient(func() *Transport {
				return NewTransport(func(context.Context, string, string) (net.Conn, error) {
					near, far := net.Pipe()
					ln <- far
					raw = &quietConn{Conn: near}
					return raw, nil
				}, &vmess.TLSConfig{Host: "example.com", SkipCertVerify: true, ClientFingerprint: browser, NextProtos: []string{"h2"}}, &Config{Host: "example.com"})
			}, 1, 0, 0)
			defer client.Close()
			open := func() net.Conn {
				conn, err := client.Dial()
				if err != nil {
					t.Fatal(err)
				}
				echo(t, conn)
				return conn
			}
			conn := open()
			time.Sleep(time.Hour)
			if raw.closed.Load() {
				t.Fatalf("%s: cut a stream", browser)
			}
			echo(t, conn)
			conn.Close()
			time.Sleep(firefoxIdle + time.Second)
			if got := raw.closed.Load(); got != want {
				t.Fatalf("%s: closed %v, want %v", browser, got, want)
			}
			open().Close()
		})
	}
}
