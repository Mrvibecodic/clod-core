// Package h2dial склеивает dial'ы HTTP/2-транспортов XHTTP и gRPC.
//
// net/http начинает свой dial на каждый запрос, которому не досталось
// соединения: залп на холодном узле открыл бы по TCP на поток. Здесь к адресу
// идёт один общий dial, остальные запросы ждут его соединения из пула.
//
// Пока сервер молчит, рядом начинается ещё одна попытка, а прежние идут своим
// чередом: так дозвонится и медленный узел, и залп, у которого первое
// рукопожатие повисло или заблокировано. В работу идёт первая удачная.
package h2dial

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/contextutils"
	"github.com/metacubex/mihomo/component/dialer"
	tlsC "github.com/metacubex/mihomo/component/tls"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
)

var (
	// backupAfter — когда начинать вторую попытку, если TCP ещё не установлен:
	// потерянный SYN ядро повторит только через секунду. Столько же ждут Chrome
	// (kMaxConnectRetryIntervalMs) и Firefox (network.http.connection-retry-timeout).
	backupAfter = 250 * time.Millisecond
	// silence — сколько сервер молчит до следующей попытки. Браузер ждал бы
	// дольше, но у сессии на соединение всего 5 секунд, и за них должны успеть
	// три попытки.
	silence = 2 * time.Second
	// attemptTimeout — предел одной попытки.
	attemptTimeout = 5 * time.Second
	// spareIdle — сколько простаивает соединение попытки, которая опоздала:
	// браузер такое не обрывает.
	spareIdle = 60 * time.Second
	// poolDelay — за сколько net/http кладёт готовое соединение в пул.
	poolDelay = 250 * time.Millisecond
)

var (
	errAbandoned = errors.New("h2dial: dial abandoned")
	errTimeout   = errors.New("h2dial: no connection in time")
)

type dialFunc = func(ctx context.Context, network, addr string) (net.Conn, error)

// Transport — HTTP/2-транспорт, чьи dial'ы склеены.
type Transport struct {
	*http.Transport
	stage *C.ConnStage

	closed context.Context
	close  context.CancelFunc

	mu    sync.Mutex
	dials map[string]*sharedDial // по адресу, как ключ пула net/http
}

// Coalesce склеивает dial'ы HTTP/2-транспорта t.
func Coalesce(t *http.Transport) *Transport {
	c := &Transport{Transport: t, stage: C.NewConnStage(), dials: make(map[string]*sharedDial)}
	c.closed, c.close = context.WithCancel(context.Background())
	dial := t.DialTLSContext
	t.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return c.dial(ctx, dial, network, addr)
	}
	return c
}

// Stage — докуда дошло последнее соединение.
func (c *Transport) Stage() *C.ConnStage { return c.stage }

// CloseIdleConnections закрывает и соединения опоздавших попыток: net/http их
// не видит.
func (c *Transport) CloseIdleConnections() {
	c.close()
	c.Transport.CloseIdleConnections()
}

type requestKey struct{}

// request — запрос, ради которого net/http дозванивается. Контекст dial'а
// отвязан от отмены запроса, но значения хранит.
type request struct {
	ctx context.Context // живёт, пока не вернулся RoundTrip

	mu       sync.Mutex
	searches int
	need     context.Context // живёт, пока последний поиск не нашёл соединения
	found    context.CancelFunc
}

func (c *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := &request{}
	var done context.CancelFunc
	r.ctx, done = context.WithCancel(context.Background())
	defer done()
	ctx := context.WithValue(req.Context(), requestKey{}, r)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) { r.search() },
		GotConn: func(httptrace.GotConnInfo) { r.stopSearch() },
	})
	return c.Transport.RoundTrip(req.WithContext(ctx))
}

func (r *request) search() {
	r.stopSearch()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.need, r.found = context.WithCancel(r.ctx)
	r.searches++
}

func (r *request) stopSearch() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.found != nil {
		r.found()
	}
}

// state: refused — соединение запрос уже получал, и оно его не приняло.
func (r *request) state() (need context.Context, refused bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.need, r.searches > 1
}

// sharedDial — dial, соединения которого ждут все запросы к адресу.
type sharedDial struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error // после done

	// Под Transport.mu.
	waiting int
	ended   bool
}

func (c *Transport) dial(ctx context.Context, dial dialFunc, network, addr string) (net.Conn, error) {
	need, refused := ctx.Value(requestKey{}).(*request).state()
	for need.Err() == nil {
		s, leads := c.join(ctx, addr, refused)
		stop := contextutils.AfterFunc(need, func() { c.leave(s, addr) })
		if leads {
			return c.lead(s, dial, network, addr)
		}
		conn, err := s.wait(ctx, need)
		if stop() {
			c.leave(s, addr)
		}
		if conn != nil || err != nil {
			return conn, err
		}
		c.forget(s, addr)
	}
	return nil, errAbandoned
}

func (c *Transport) join(ctx context.Context, addr string, refused bool) (s *sharedDial, leads bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s = c.dials[addr]
	if s == nil || s.ended && refused {
		leads = true
		s = &sharedDial{done: make(chan struct{})}
		s.ctx, s.cancel = context.WithCancel(ctx)
		c.dials[addr] = s
	}
	s.waiting++
	return s, leads
}

// leave: последний ждущий обрывает dial, который ещё идёт. После удачного
// dial'а его контекст не отменяется: к нему привязаны обёртки соединения.
func (c *Transport) leave(s *sharedDial, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.waiting--; s.waiting == 0 && !s.ended {
		s.cancel()
		c.forgetLocked(s, addr)
	}
}

func (c *Transport) forget(s *sharedDial, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetLocked(s, addr)
}

func (c *Transport) forgetLocked(s *sharedDial, addr string) {
	if c.dials[addr] == s {
		delete(c.dials, addr)
	}
}

// wait ждёт, пока соединение s не придёт запросу из пула. Без ошибки — не
// пришло, пора дозваниваться самому.
func (s *sharedDial) wait(ctx, need context.Context) (net.Conn, error) {
	done := s.done
	var late <-chan time.Time
	for {
		select {
		case <-done:
			if s.err != nil {
				return nil, s.err
			}
			done, late = nil, time.After(poolDelay)
		case <-late:
			return nil, nil
		case <-need.Done():
			return nil, errAbandoned
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Transport) lead(s *sharedDial, dial dialFunc, network, addr string) (net.Conn, error) {
	conn, err := c.race(s.ctx, dial, network, addr)
	c.mu.Lock()
	s.ended = true
	if err == nil && s.ctx.Err() != nil {
		err = errAbandoned
	}
	if err != nil {
		c.forgetLocked(s, addr)
	}
	c.mu.Unlock()
	s.err = err
	close(s.done)
	if err != nil {
		s.cancel()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	c.stage.Ready()
	// Запрос, пришедший до того, как соединение легло в пул, ждёт его, а не
	// дозванивается сам.
	time.AfterFunc(poolDelay, func() { c.forget(s, addr) })
	return conn, nil
}

type result struct {
	conn net.Conn
	err  error
}

// race дозванивается, начиная новую попытку каждый раз, когда сервер молчит.
func (c *Transport) race(ctx context.Context, dial dialFunc, network, addr string) (net.Conn, error) {
	p := &progress{stage: c.stage, began: time.Now()}
	ctx = dialer.WithResolving(context.WithValue(ctx, progressKey{}, p), p.lookup)
	results, won := make(chan result), make(chan struct{})
	defer close(won)
	running := 0
	start := func() {
		c.stage.Dial()
		p.mark()
		running++
		ctx := ctx
		if p.up.Load() { // сервер мог замолчать из-за билета
			ctx = tlsC.WithoutTicket(ctx)
		}
		go func() {
			conn, err := attempt(ctx, dial, network, addr)
			select {
			case results <- result{conn, err}:
			case <-won:
				if conn != nil {
					c.keepSpare(ctx, conn)
				}
			}
		}()
	}
	start()
	patience := backupAfter
	tick := time.NewTimer(patience)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if p.up.Load() {
				patience = silence
			}
			if left := patience - p.quiet(); left > 0 {
				tick.Reset(left)
			} else if p.resolving.Load() > 0 { // новая попытка ждала бы тот же ответ DNS
				tick.Reset(backupAfter)
			} else {
				start()
				patience = silence
				tick.Reset(patience)
			}
		case r := <-results:
			running--
			if r.err == nil {
				return r.conn, nil
			}
			if running > 0 {
				continue
			}
			if r.err != errTimeout { // сервер отказал
				return nil, r.err
			}
			start()
		case <-ctx.Done():
			return nil, errAbandoned
		}
	}
}

func attempt(ctx context.Context, dial dialFunc, network, addr string) (net.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	limit := time.AfterFunc(attemptTimeout, cancel)
	conn, err := dial(ctx, network, addr)
	if !limit.Stop() {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, errTimeout
	}
	if err != nil {
		cancel()
		return nil, err
	}
	return conn, nil
}

// keepSpare держит соединение опоздавшей попытки без дела.
func (c *Transport) keepSpare(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	defer contextutils.AfterFunc(ctx, func() { _ = conn.Close() })()
	defer contextutils.AfterFunc(c.closed, func() { _ = conn.Close() })()
	_ = conn.SetReadDeadline(time.Now().Add(spareIdle))
	_, _ = io.Copy(io.Discard, conn)
}

type progressKey struct{}

// progress — чего дождались от сервера, пока идёт race.
type progress struct {
	stage     *C.ConnStage
	up        atomic.Bool // TCP первой из попыток установлен
	began     time.Time
	last      atomic.Int64 // когда сервер отвечал или началась попытка, от began
	resolving atomic.Int32 // попытки, которые ищут адрес сервера
}

func (p *progress) mark() { p.last.Store(int64(time.Since(p.began))) }

func (p *progress) quiet() time.Duration { return time.Since(p.began) - time.Duration(p.last.Load()) }

func (p *progress) lookup() (done func()) {
	p.resolving.Add(1)
	return func() { p.resolving.Add(-1) }
}

// TCPUp отмечает, что TCP dial'а с контекстом ctx установлен и дальше идёт
// рукопожатие. Возвращённое соединение замечает, что сервер отвечает.
func TCPUp(ctx context.Context, conn net.Conn) net.Conn {
	p, ok := ctx.Value(progressKey{}).(*progress)
	if !ok {
		return conn
	}
	if p.up.CompareAndSwap(false, true) {
		p.mark()
		p.stage.Up()
	}
	return &watchedConn{conn, p}
}

type watchedConn struct {
	net.Conn
	p *progress
}

func (c *watchedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.p.mark()
	}
	return n, err
}

func (c *watchedConn) Upstream() any { return c.Conn }
