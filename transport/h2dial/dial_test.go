//go:debug asynctimerchan=0

//go:build go1.25

package h2dial

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math/rand"
	"net"
	stdhttp "net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/mihomo/common/httputils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/dialer"
	tlsC "github.com/metacubex/mihomo/component/tls"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
)

var errRefused = errors.New("refused")

type pipeListener chan net.Conn

func (l pipeListener) Accept() (net.Conn, error) {
	conn, ok := <-l
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (l pipeListener) Close() error   { close(l); return nil }
func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// path — что будет с одной попыткой.
type path struct {
	lookup time.Duration // сколько ищется адрес
	tcp    time.Duration // когда установлен TCP
	hello  time.Duration // сколько сервер молчит после него
	half   bool          // после начала ответа сервер замолкает
	lag    time.Duration // на сколько опаздывает каждое чтение
	err    error
}

const never = 1000 * time.Hour

// stand — транспорт и сервер, между которыми попытки идут по path.
type stand struct {
	*Transport
	t      *testing.T
	path   func(n int, at time.Duration) path
	ln     pipeListener
	began  time.Time
	mu     sync.Mutex
	starts []time.Duration
	conns  []*standConn
	full   []bool // попытка шла без билета
}

type standConn struct {
	net.Conn
	far    net.Conn
	ctx    context.Context
	lag    time.Duration
	closed atomic.Bool
}

func (c *standConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	time.Sleep(c.lag)
	return n, err
}

func (c *standConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func wait(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newStand(t *testing.T, streams int, path func(n int, at time.Duration) path) *stand {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	s := &stand{t: t, path: path, ln: make(pipeListener), began: time.Now()}
	srv := &stdhttp.Server{
		Handler: stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			time.Sleep(10 * time.Millisecond)
			_, _ = w.Write([]byte("ok"))
		}),
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}},
		HTTP2:     &stdhttp.HTTP2Config{MaxConcurrentStreams: streams},
	}
	go srv.ServeTLS(s.ln, "", "")
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	s.Transport = Coalesce(&http.Transport{DialTLSContext: s.dial, Protocols: protocols})
	t.Cleanup(func() {
		httputils.CloseTransport(s.Transport)
		time.Sleep(time.Minute)
		srv.Close()
	})
	return s
}

func (s *stand) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	s.mu.Lock()
	at := time.Since(s.began)
	s.starts = append(s.starts, at)
	s.full = append(s.full, !tlsC.TakesTicket(tlsC.WithRedial(ctx, "", func(context.Context) (net.Conn, error) { return nil, errRefused })))
	p := s.path(len(s.starts), at)
	s.mu.Unlock()
	found := dialer.Resolving(ctx)
	err := wait(ctx, p.lookup)
	found()
	if err == nil {
		err = wait(ctx, p.tcp)
	}
	if err == nil {
		err = p.err
	}
	if err != nil {
		return nil, err
	}
	near, far := net.Pipe()
	conn := &standConn{Conn: near, far: far, ctx: ctx, lag: p.lag}
	s.mu.Lock()
	s.conns = append(s.conns, conn)
	s.mu.Unlock()
	if p.half {
		go func() {
			_, _ = far.Read(make([]byte, 4096))
			_, _ = far.Write([]byte{22, 3, 3, 1, 0, 2})
		}()
	} else if p.hello != never {
		time.AfterFunc(p.hello, func() { s.ln <- far })
	}
	tc := tls.Client(TCPUp(ctx, conn), &tls.Config{NextProtos: []string{"h2"}, InsecureSkipVerify: true})
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return tc, nil
}

func (s *stand) get(ctx context.Context, host string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", "https://"+host+"/", nil)
	resp, err := s.RoundTrip(req)
	if err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return err
}

// burst — n запросов разом; сколько из них не прошло и за сколько.
func (s *stand) burst(n int, timeout time.Duration) (failed int, took time.Duration) {
	began := time.Now()
	errs := make(chan error, n)
	for range n {
		go func() { errs <- s.get(context.Background(), "a.example", timeout) }()
	}
	for range n {
		if <-errs != nil {
			failed++
		}
	}
	return failed, time.Since(began)
}

func (s *stand) open() (n int) {
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		if !c.closed.Load() {
			n++
		}
	}
	return n
}

// drop: сервер рвёт все соединения.
func (s *stand) drop() {
	s.mu.Lock()
	for _, c := range s.conns {
		_ = c.far.Close()
	}
	s.mu.Unlock()
	synctest.Wait()
}

func (s *stand) dialsAt(want ...time.Duration) {
	s.t.Helper()
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	near := func(a, b time.Duration) bool { return (a - b).Abs() <= 20*time.Millisecond }
	if !slices.EqualFunc(s.starts, want, near) {
		s.t.Fatalf("dials at %v, want %v", s.starts, want)
	}
}

func bubble(t *testing.T, name string, f func(t *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
}

func steady(p path) func(int, time.Duration) path {
	return func(int, time.Duration) path { return p }
}

func first(p, others path) func(int, time.Duration) path {
	return func(n int, _ time.Duration) path {
		if n == 1 {
			return p
		}
		return others
	}
}

const ms = time.Millisecond

// Сессия ждёт соединения 5 секунд. Залп должен пережить всё, что за это время
// проходит, и не открыть лишнего.
func TestBurst(t *testing.T) {
	for name, tc := range map[string]struct {
		path  func(int, time.Duration) path
		took  time.Duration
		dials []time.Duration
	}{
		"healthy":           {steady(path{tcp: 50 * ms}), 60 * ms, []time.Duration{0}},
		"slow handshake":    {steady(path{hello: 1900 * ms}), 1910 * ms, []time.Duration{0}},
		"slow server":       {steady(path{hello: 3900 * ms}), 3910 * ms, []time.Duration{0, 2000 * ms}},
		"long way":          {steady(path{tcp: 1400 * ms, hello: 1400 * ms}), 2810 * ms, []time.Duration{0, 250 * ms}},
		"lost SYN":          {first(path{tcp: never}, path{}), 260 * ms, []time.Duration{0, 250 * ms}},
		"first hangs":       {first(path{hello: never}, path{}), 2010 * ms, []time.Duration{0, 2000 * ms}},
		"hangs half way":    {first(path{half: true}, path{}), 2010 * ms, []time.Duration{0, 2000 * ms}},
		"second refused":    {func(n int, _ time.Duration) path { return []path{{tcp: 600 * ms}, {err: errRefused}}[n-1] }, 610 * ms, []time.Duration{0, 250 * ms}},
		"first refused":     {first(path{tcp: 300 * ms, err: errRefused}, path{tcp: 200 * ms}), 460 * ms, []time.Duration{0, 250 * ms}},
		"long lookup":       {steady(path{lookup: 1600 * ms}), 1610 * ms, []time.Duration{0}},
		"lost after lookup": {first(path{lookup: 300 * ms, tcp: never}, path{}), 510 * ms, []time.Duration{0, 500 * ms}},
		"blocked for 3 s": {func(_ int, at time.Duration) path {
			if at < 3*time.Second {
				return path{hello: never}
			}
			return path{}
		}, 4010 * ms, []time.Duration{0, 2000 * ms, 4000 * ms}},
	} {
		bubble(t, name, func(t *testing.T) {
			s := newStand(t, 0, tc.path)
			failed, took := s.burst(30, 5*time.Second)
			if failed != 0 {
				t.Fatalf("%d of 30 requests failed", failed)
			}
			if d := took - tc.took; d.Abs() > 30*ms {
				t.Fatalf("took %v, want %v", took, tc.took)
			}
			s.dialsAt(tc.dials...)
			if failed, _ = s.burst(30, 5*time.Second); failed != 0 {
				t.Fatalf("%d of 30 requests failed over the warm connection", failed)
			}
			s.dialsAt(tc.dials...)
		})
	}
}

// Пока сервер не отвечает, новая попытка идёт раз в 2 секунды, сколько бы
// запросов ни ждало, и только пока кто-то ждёт.
func TestBlockedServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{hello: never}))
		for range 9 {
			go s.burst(5, 5*time.Second)
			time.Sleep(time.Second)
		}
		if got := s.open(); got > 3 {
			t.Fatalf("%d connections open at once", got)
		}
		time.Sleep(time.Minute)
		s.dialsAt(0, 2*time.Second, 4*time.Second, 6*time.Second, 8*time.Second, 10*time.Second, 12*time.Second)
		if got := s.open(); got != 0 {
			t.Fatalf("%d connections left open", got)
		}
	})
}

// Адрес ищется дольше срока попытки: запросы ждут свой срок, а не её.
func TestHungLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, first(path{lookup: never}, path{}))
		go s.burst(1, 5*time.Second)
		time.Sleep(4 * time.Second)
		if failed, _ := s.burst(5, 5*time.Second); failed != 0 {
			t.Fatalf("%d of 5 requests failed", failed)
		}
		s.dialsAt(0, 5*time.Second)
	})
}

func TestRefusalGoesToAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, first(path{tcp: 50 * ms, err: errRefused}, path{}))
		if failed, took := s.burst(30, 5*time.Second); failed != 30 || took > 100*ms {
			t.Fatalf("%d of 30 requests failed in %v", failed, took)
		}
		s.dialsAt(0)
		if failed, _ := s.burst(30, 5*time.Second); failed != 0 {
			t.Fatalf("%d of 30 requests failed after the refusal", failed)
		}
		s.dialsAt(0, 50*ms)
	})
}

// Dial идёт, пока его ждёт хоть один запрос, неважно какой.
func TestDialLastsAsLongAsItIsWaitedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, func(n int, _ time.Duration) path {
			if n == 1 {
				return path{hello: 150 * ms}
			}
			return path{hello: never}
		})
		go s.burst(1, 50*ms)
		time.Sleep(10 * ms)
		if failed, _ := s.burst(5, 5*time.Second); failed != 0 {
			t.Fatalf("%d of 5 requests failed after the first one left", failed)
		}
		s.dialsAt(0)
		s.drop()
		if failed, _ := s.burst(5, 100*ms); failed != 5 {
			t.Fatal("got an answer from a silent server")
		}
		if got := s.open(); got != 0 {
			t.Fatalf("%d connections open that nobody waits for", got)
		}
		s.path = steady(path{})
		if _, took := s.burst(5, 5*time.Second); took > 50*ms {
			t.Fatalf("the next request took %v", took)
		}
	})
}

// Сервер отвечает медленно, но не молчит.
func TestSlowAnswerIsNotSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{lag: 1500 * ms}))
		if failed, _ := s.burst(5, 30*time.Second); failed != 0 {
			t.Fatalf("%d of 5 requests failed", failed)
		}
		s.dialsAt(0)
	})
}

// Сервер мог замолчать из-за билета REALITY, а потерянный SYN тут ни при чём.
func TestTicketIsNotOfferedToASilentServer(t *testing.T) {
	for name, tc := range map[string]struct {
		first path
		full  []bool
	}{
		"silent":   {path{hello: never}, []bool{false, true}},
		"lost SYN": {path{tcp: never}, []bool{false, false}},
	} {
		bubble(t, name, func(t *testing.T) {
			s := newStand(t, 0, first(tc.first, path{}))
			s.burst(5, 5*time.Second)
			if !slices.Equal(s.full, tc.full) {
				t.Fatalf("full handshakes: %v, want %v", s.full, tc.full)
			}
		})
	}
}

// Рукопожатие прошло, а соединение умерло: ждущие не висят.
func TestDeadConnectionDoesNotHoldTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{}))
		dial := s.DialTLSContext
		s.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			if err == nil && len(s.starts) == 1 {
				_ = conn.Close()
			}
			return conn, err
		}
		if failed, took := s.burst(10, 5*time.Second); failed > 1 || took > time.Second {
			t.Fatalf("%d of 10 requests failed, took %v", failed, took)
		}
	})
}

// Опоздавшее соединение простаивает, как у браузера, а не обрывается.
func TestSpare(t *testing.T) {
	old := spareIdle
	spareIdle = 5 * time.Second // сервер теста сам закрывает такое через 10
	t.Cleanup(func() { spareIdle = old })
	for name, tc := range map[string]struct {
		end   func(*stand)
		after time.Duration
		left  int
	}{
		"by itself":          {func(*stand) {}, 2 * time.Second, 1},
		"with the server":    {(*stand).drop, 0, 0},
		"with the transport": {func(s *stand) { httputils.CloseTransport(s.Transport) }, 0, 0},
	} {
		bubble(t, name, func(t *testing.T) {
			s := newStand(t, 0, steady(path{tcp: 300 * ms, hello: 300 * ms}))
			if failed, _ := s.burst(30, 5*time.Second); failed != 0 {
				t.Fatalf("%d of 30 requests failed", failed)
			}
			s.dialsAt(0, 250*ms)
			time.Sleep(spareIdle - time.Second)
			if got := s.open(); got != 2 {
				t.Fatalf("%d connections open, want the working one and the spare", got)
			}
			tc.end(s)
			time.Sleep(tc.after)
			if got := s.open(); got != tc.left {
				t.Fatalf("%d connections open in the end, want %d", got, tc.left)
			}
		})
	}
}

// Опоздавшая попытка тоже кончается в свой срок.
func TestHungSpareEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, first(path{hello: never}, path{}))
		s.burst(5, 5*time.Second)
		time.Sleep(attemptTimeout - 2100*ms)
		if got := s.open(); got != 2 {
			t.Fatalf("%d connections open, want 2: the handshake is not cut", got)
		}
		time.Sleep(200 * ms)
		if got := s.open(); got != 1 {
			t.Fatalf("%d connections open, want the working one", got)
		}
	})
}

// К контексту рабочего соединения привязаны его обёртки.
func TestContextOfTheConnectionLives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{}))
		s.burst(5, 5*time.Second)
		time.Sleep(time.Hour)
		if err := s.conns[0].ctx.Err(); err != nil {
			t.Fatal(err)
		}
	})
}

// Соединение не берёт больше потоков: нужны ещё, но не по одному на запрос.
func TestStreamLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 5, steady(path{tcp: 2 * ms}))
		if failed, took := s.burst(30, 5*time.Second); failed != 0 || took > 3*time.Second {
			t.Fatalf("%d of 30 requests failed, took %v", failed, took)
		}
		if got := len(s.starts); got > 10 {
			t.Fatalf("%d dials", got)
		}
	})
}

func TestEachAddressHasItsDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{tcp: 50 * ms}))
		var wg sync.WaitGroup
		for i := range 40 {
			wg.Go(func() {
				if err := s.get(context.Background(), []string{"a.example", "b.example"}[i%2], time.Second); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		s.dialsAt(0, 0)
	})
}

func TestTraceOfTheRequestStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{}))
		got := false
		ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { got = true }})
		if err := s.get(ctx, "a.example", time.Second); err != nil || !got {
			t.Fatalf("got %v, %v", got, err)
		}
	})
}

// Запрос приходит, когда dial уже кончился, а соединения в пуле ещё нет.
func TestRequestBeforeTheConnectionIsInThePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, 0, steady(path{}))
		dial := s.DialTLSContext
		s.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			time.Sleep(150 * ms)
			return conn, err
		}
		go s.burst(1, 5*time.Second)
		time.Sleep(50 * ms)
		if failed, _ := s.burst(5, 5*time.Second); failed != 0 {
			t.Fatalf("%d of 5 requests failed", failed)
		}
		s.dialsAt(0)
	})
}

// Запросы с разными сроками, сервер то рвёт соединения, то молчит: ни один не
// переживает свой срок, и после всего ничего не остаётся.
func TestChurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		paths := []path{{}, {tcp: 300 * ms}, {hello: 400 * ms}, {hello: never}, {tcp: never}, {half: true}, {err: errRefused}, {lookup: 300 * ms}}
		s := newStand(t, 8, func(int, time.Duration) path { return paths[rand.Intn(len(paths))] })
		stop := time.Now().Add(time.Minute)
		var wg sync.WaitGroup
		for range 40 {
			wg.Go(func() {
				for time.Now().Before(stop) {
					timeout := time.Duration(1+rand.Intn(5000)) * ms
					began := time.Now()
					_ = s.get(context.Background(), "a.example", timeout)
					if took := time.Since(began); took > timeout+ms {
						t.Errorf("a request with %v took %v", timeout, took)
					}
					time.Sleep(time.Duration(rand.Intn(100)) * ms)
				}
			})
		}
		for time.Now().Before(stop) {
			time.Sleep(time.Duration(100+rand.Intn(3000)) * ms)
			s.drop()
		}
		wg.Wait()
		httputils.CloseTransport(s.Transport)
		time.Sleep(attemptTimeout)
		if got := s.open(); got != 0 {
			t.Fatalf("%d connections left open", got)
		}
	})
}
