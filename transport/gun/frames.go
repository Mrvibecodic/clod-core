package gun

import (
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"
	"time"

	tlsC "github.com/metacubex/mihomo/component/tls"

	"github.com/metacubex/randv2"
)

const (
	clientPrefaceLen = len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	frameHeaderLen   = 9
	windowUpdateLen  = frameHeaderLen + 4

	frameData         = 0x0
	frameHeaders      = 0x1
	frameRSTStream    = 0x3
	framePing         = 0x6
	frameWindowUpdate = 0x8

	settingMaxFrameSize = 0x5
	settingLen          = 6
	gunFrameSize        = 16384

	flagEndStream  = 0x1
	flagEndHeaders = 0x4
	flagPadded     = 0x8

	maxWindowStep  = 256 << 10
	connWindowStep = 4 << 20
	maxHeldWindows = 1024

	quietBeforePing  = 10 * time.Second
	silentTimeout    = 15 * time.Second
	quietBeforeClose = 60 * time.Second
	gunPatience      = 5 * time.Minute

	// Серверы на gRPC-Go рвут соединение за три PING чаще раза в 5 минут, но
	// забывают о них, отправив заголовки или данные. Другие серверы PING не
	// считают, их видно по кадрам больше gunFrameSize в SETTINGS.
	pingAgain   = 6 * time.Minute
	silenceStep = 5 * time.Second

	// Firefox шлёт PING по таймеру. Раньше — только если сервер firefoxPatience
	// не отвечает на запрос.
	firefoxPing     = 58 * time.Second
	FirefoxIdle     = 170 * time.Second // столько он держит соединение без запросов
	firefoxPatience = 5 * time.Second

	minFirstPadding   = 190
	minHeadersPadding = 40
	maxHeadersPadding = 255
	maxPaddedHeaders  = 16384 - 1 - maxHeadersPadding

	paddedRecords    = 8
	maxRecordPadding = 255

	hunkHeaderLen = 5 + 1 + 2
)

// MaxData — сколько байт тела запроса браузер кладёт в кадр DATA. Кадр уходит
// своей записью TLS, у Chrome — полной.
func MaxData(browser string) int {
	if browser == tlsC.Firefox {
		return 16000
	}
	return tlsC.MaxRecord - frameHeaderLen
}

// windowSteps — сколько принятых байт браузер копит до WINDOW_UPDATE потока и соединения.
type windowSteps struct {
	stream, conn uint32
	// late — подтверждение уходит и раньше шага, если прошлое было так давно.
	late time.Duration
	// apart — каждое подтверждение идёт своей записью TLS.
	apart bool
}

func stepsOf(browser string) windowSteps {
	switch browser {
	case tlsC.Firefox:
		return windowSteps{stream: 4 << 20, conn: 4 << 20, apart: true}
	case tlsC.Safari:
		return windowSteps{stream: 500000, conn: 5 << 20}
	}
	return windowSteps{stream: 3 << 20, conn: 15 << 19, late: 5 * time.Second, apart: true}
}

// DefaultWindow — окно потока. Пока подтверждение копится, серверу остаётся не
// меньше 3 МБ. Окно больше растит очередь: рядом с загрузками запросы ждут дольше.
func DefaultWindow(browser string) int {
	switch browser {
	case tlsC.Firefox:
		return 7 << 20
	case tlsC.Safari:
		return 9 << 19
	}
	return 6 << 20
}

type heldWindow struct {
	bytes uint32
	since time.Time
}

type frameConn struct {
	net.Conn
	skip    int
	padding int
	padded  bool
	plain   bool
	steps   windowSteps
	head    [windowUpdateLen]byte
	filled  int
	held    map[uint32]heldWindow
	out     []byte

	records *tlsC.RecordWriter
	full    int // запись с кадром DATA на MaxData
	short   map[uint32]int
	pad     bool

	onSilent func()
	patience time.Duration
	asked    bool
	pingID   uint64
	lastRead atomic.Int64
	pinging  atomic.Bool
	writing  atomic.Bool
	watched  atomic.Bool
	closed   atomic.Bool

	strict   atomic.Bool // сервер может оборвать соединение за частые PING
	first    []byte      // начало ответа, пока не пришли SETTINGS целиком
	greeted  bool
	timer    bool // PING по таймеру, как у Firefox
	askedAt  int64
	checking bool
	mu       sync.Mutex // запись и PING по таймеру
	answered atomic.Bool
	pingedAt time.Time
	inSkip   int
	inHead   [frameHeaderLen]byte
	inFilled int
}

// newFrameConn — для gRPC. Про onSilent см. NewWindowConn, только начатые запросы
// ждут ответа gunPatience, а если сервер считает PING, без его ответа они
// повторяются не раньше pingAgain. Если не считает, с отпечатком Firefox PING
// идёт по таймеру, а не с запросом.
func newFrameConn(conn net.Conn, browser string, onSilent func()) *frameConn {
	c := &frameConn{
		Conn:    conn,
		skip:    clientPrefaceLen,
		steps:   stepsOf(browser),
		held:    make(map[uint32]heldWindow),
		records: tlsC.NewRecordWriter(conn),
		full:    frameHeaderLen + MaxData(browser),
		short:   make(map[uint32]int),

		onSilent: onSilent,
		patience: gunPatience,
		timer:    browser == tlsC.Firefox,
	}
	c.strict.Store(true)
	c.lastRead.Store(time.Now().UnixNano())
	return c
}

// NewWindowConn копит WINDOW_UPDATE, как браузер, а при заданном окне отдаёт их
// на 1/16 окна, но не реже чем на 256 КБ. Остальные кадры проходят без изменений.
//
// С onSilent соединение проверяется, как в Chrome: PING уходит только вместе с
// запросом после quietBeforePing тишины, а с отпечатком Firefox — по таймеру.
// Нет ответа или запись зависла — onSilent уводит новые запросы, а начатые ждут,
// пока тишина не продлится quietBeforeClose.
func NewWindowConn(conn net.Conn, window int, browser string, onSilent func()) net.Conn {
	steps := stepsOf(browser)
	if window != 0 {
		step := window / 16
		if step > maxWindowStep {
			step = maxWindowStep
		}
		steps = windowSteps{stream: uint32(step), conn: connWindowStep}
	}
	c := &frameConn{
		Conn:     conn,
		plain:    true,
		skip:     clientPrefaceLen,
		steps:    steps,
		held:     make(map[uint32]heldWindow),
		onSilent: onSilent,
		timer:    onSilent != nil && browser == tlsC.Firefox,
	}
	c.lastRead.Store(time.Now().UnixNano())
	if c.timer {
		time.AfterFunc(firefoxPing, c.pingOnTime)
	}
	return c
}

func (c *frameConn) NetConn() net.Conn {
	if conn, ok := c.Conn.(interface{ NetConn() net.Conn }); ok {
		return conn.NetConn()
	}
	return nil
}

func (c *frameConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 && c.onSilent != nil {
		c.lastRead.Store(time.Now().UnixNano())
		c.pinging.Store(false)
		if c.strict.Load() {
			c.greet(b[:n])
			c.received(b[:n])
		}
	}
	return n, err
}

// greet узнаёт по SETTINGS, считает ли сервер PING.
func (c *frameConn) greet(b []byte) {
	if c.greeted {
		return
	}
	c.first = append(c.first, b...)
	if len(c.first) < frameHeaderLen {
		return
	}
	end := frameHeaderLen + int(c.first[0])<<16 + int(c.first[1])<<8 + int(c.first[2])
	if len(c.first) < end {
		return
	}
	for s := c.first[frameHeaderLen:end]; len(s) >= settingLen; s = s[settingLen:] {
		if binary.BigEndian.Uint16(s) == settingMaxFrameSize && binary.BigEndian.Uint32(s[2:]) > gunFrameSize {
			c.strict.Store(false)
			if c.timer {
				time.AfterFunc(firefoxPing, c.pingOnTime)
			}
		}
	}
	c.first, c.greeted = nil, true
}

// received замечает HEADERS и DATA сервера.
func (c *frameConn) received(b []byte) {
	for len(b) > 0 {
		if c.inSkip > 0 {
			n := c.inSkip
			if n > len(b) {
				n = len(b)
			}
			c.inSkip -= n
			b = b[n:]
			continue
		}
		n := copy(c.inHead[c.inFilled:], b)
		c.inFilled += n
		b = b[n:]
		if c.inFilled == frameHeaderLen {
			if c.inHead[3] == frameData || c.inHead[3] == frameHeaders {
				c.answered.Store(true)
			}
			c.inSkip = int(c.inHead[0])<<16 | int(c.inHead[1])<<8 | int(c.inHead[2])
			c.inFilled = 0
		}
	}
}

func (c *frameConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func (c *frameConn) Write(b []byte) (int, error) {
	if c.onSilent != nil {
		c.writing.Store(true)
		defer c.writing.Store(false)
		c.watch()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	total := len(b)
	if c.padding == 0 && c.skip >= total {
		n, err := c.Conn.Write(b)
		c.skip -= n
		if err == nil {
			err = c.pingAsked()
		}
		return n, err
	}
	c.out = c.out[:0]
	for len(b) > 0 {
		if c.skip > 0 {
			n := c.skip
			if n > len(b) {
				n = len(b)
			}
			c.out = append(c.out, b[:n]...)
			b = b[n:]
			c.skip -= n
			c.endFrame()
			continue
		}
		want := frameHeaderLen
		if c.filled >= frameHeaderLen {
			want = windowUpdateLen
		}
		n := copy(c.head[c.filled:want], b)
		c.filled += n
		b = b[n:]
		if c.filled == want {
			if err := c.frame(); err != nil {
				return 0, err
			}
		}
	}
	if err := c.flush(); err != nil {
		return 0, err
	}
	if err := c.pingAsked(); err != nil {
		return 0, err
	}
	return total, nil
}

func (c *frameConn) flush() error {
	if len(c.out) == 0 {
		return nil
	}
	err := c.send()
	c.out = c.out[:0]
	return err
}

// pingAsked шлёт PING за заголовками запроса.
func (c *frameConn) pingAsked() error {
	if !c.asked || c.skip > 0 || c.filled > 0 {
		return nil
	}
	c.asked = false
	if !c.quiet() {
		return nil
	}
	return c.ping()
}

// quiet — пора ли проверить соединение.
func (c *frameConn) quiet() bool {
	if c.onSilent == nil || c.onTimer() || c.pinging.Load() || c.quietFor() <= quietBeforePing {
		return false
	}
	return !c.strict.Load() || c.answered.Load() || c.pingedAt.IsZero() || time.Since(c.pingedAt) >= pingAgain
}

func (c *frameConn) onTimer() bool { return c.timer && !c.strict.Load() }

func (c *frameConn) pingOnTime() {
	next := firefoxPing - c.quietFor()
	if next <= 0 || next > firefoxPing {
		c.mu.Lock()
		c.pingNow()
		c.mu.Unlock()
		next = firefoxPing
	}
	if !c.closed.Load() {
		time.AfterFunc(next, c.pingOnTime)
	}
}

// ask ждёт ответа на запрос: по таймеру замолчавшее соединение нашлось бы
// минутой позже.
func (c *frameConn) ask() {
	c.askedAt = time.Now().UnixNano()
	if c.onTimer() && !c.checking {
		c.checkLater()
	}
}

func (c *frameConn) checkLater() {
	c.checking = true
	asked := c.askedAt
	time.AfterFunc(firefoxPatience, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.checking = false
		if read := c.lastRead.Load(); read < asked {
			c.pingNow()
		} else if read < c.askedAt {
			c.checkLater()
		}
	})
}

func (c *frameConn) pingNow() {
	if !c.closed.Load() && !c.pinging.Load() && c.skip == 0 && c.filled == 0 {
		c.pinging.Store(true) // до watch: без ожидания он кончается
		c.watch()
		_ = c.ping()
	}
}

func (c *frameConn) ping() error {
	c.pinging.Store(true)
	c.answered.Store(false)
	c.pingedAt = time.Now()
	c.pingID++
	frame := append(make([]byte, 0, frameHeaderLen+8), 0, 0, 8, framePing, 0, 0, 0, 0, 0)
	_, err := c.Conn.Write(binary.BigEndian.AppendUint64(frame, c.pingID))
	return err
}

// quietFor считает и сон устройства.
func (c *frameConn) quietFor() time.Duration {
	return time.Duration(time.Now().UnixNano() - c.lastRead.Load())
}

// watch следит за тишиной, пока ждут ответа на PING или конца записи. Сон
// устройства сюда не входит: после него соединению тоже дают silentTimeout.
func (c *frameConn) watch() {
	if !c.watched.CompareAndSwap(false, true) {
		return
	}
	last, waited := c.lastRead.Load(), time.Duration(0)
	var look func()
	look = func() {
		if c.closed.Load() {
			return
		}
		if !c.pinging.Load() && !c.writing.Load() {
			c.watched.Store(false)
			if c.pinging.Load() || c.writing.Load() {
				c.watch()
			}
			return
		}
		waited += silenceStep
		if read := c.lastRead.Load(); read != last {
			last, waited = read, 0
		}
		if waited > silentTimeout {
			if c.quietFor() >= quietBeforeClose && waited >= c.patience {
				_ = c.Close()
				return
			}
			c.onSilent()
		}
		time.AfterFunc(silenceStep, look)
	}
	time.AfterFunc(silenceStep, look)
}

func (c *frameConn) send() (err error) {
	pad := c.pad
	c.pad = false
	if pad && c.records != nil && len(c.out)+maxRecordPadding <= c.full {
		_, err = c.records.WriteRecord(c.out, randv2.IntN(maxRecordPadding+1))
	} else {
		_, err = c.Conn.Write(c.out)
	}
	return
}

func (c *frameConn) frame() error {
	length := int(c.head[0])<<16 | int(c.head[1])<<8 | int(c.head[2])
	stream := binary.BigEndian.Uint32(c.head[5:]) & 0x7fffffff
	switch c.head[3] {
	case frameWindowUpdate:
		if c.filled == windowUpdateLen {
			c.filled = 0
			return c.hold(stream, binary.BigEndian.Uint32(c.head[frameHeaderLen:])&0x7fffffff)
		}
		return nil
	case frameRSTStream:
		delete(c.held, stream)
		delete(c.short, stream)
	case frameData:
		if length > 0 {
			c.ask()
		}
		if length > 0 && c.quiet() {
			if err := c.flush(); err != nil {
				return err
			}
			if err := c.ping(); err != nil {
				return err
			}
		}
		if !c.plain {
			c.data(stream, length)
		}
	case frameHeaders:
		c.ask()
		c.asked = c.onSilent != nil && c.head[4]&flagEndHeaders != 0
		if !c.plain && c.head[4]&flagPadded == 0 && length <= maxPaddedHeaders {
			least := minHeadersPadding
			if !c.padded {
				least = minFirstPadding
			}
			c.padded = true
			c.padding = least + randv2.IntN(maxHeadersPadding-least+1)
			c.head[4] |= flagPadded
			putFrameLength(c.head[:], length+1+c.padding)
		}
	}
	c.out = append(c.out, c.head[:frameHeaderLen]...)
	if c.padding > 0 {
		c.out = append(c.out, byte(c.padding))
	}
	c.filled = 0
	c.skip = length
	c.endFrame()
	return nil
}

func (c *frameConn) data(stream uint32, length int) {
	if length > 0 && frameHeaderLen+length+maxRecordPadding <= c.full && c.short[stream] < paddedRecords {
		if len(c.short) >= maxHeldWindows {
			c.short = make(map[uint32]int)
		}
		c.short[stream]++
		c.pad = true
	}
	if c.head[4]&flagEndStream != 0 {
		delete(c.short, stream)
	}
}

func (c *frameConn) endFrame() {
	if c.skip == 0 && c.padding > 0 {
		c.out = append(c.out, make([]byte, c.padding)...)
		c.padding = 0
	}
}

func (c *frameConn) hold(stream, increment uint32) error {
	step := c.steps.stream
	if stream == 0 {
		step = c.steps.conn
	}
	held, ok := c.held[stream]
	if !ok {
		held.since = time.Now()
	}
	held.bytes += increment
	c.held[stream] = held
	if held.bytes >= step || c.steps.late > 0 && time.Since(held.since) >= c.steps.late {
		if err := c.release(stream); err != nil {
			return err
		}
	}
	if len(c.held) > maxHeldWindows {
		for stream, held := range c.held {
			if held.bytes > 0 {
				c.update(stream, held.bytes)
			}
		}
		c.held = make(map[uint32]heldWindow)
	}
	return nil
}

func (c *frameConn) release(stream uint32) error {
	if c.steps.apart && len(c.out) == windowUpdateLen && c.out[3] == frameWindowUpdate {
		if err := c.flush(); err != nil {
			return err
		}
	}
	c.update(stream, c.held[stream].bytes)
	c.held[stream] = heldWindow{since: time.Now()}
	return nil
}

func (c *frameConn) update(stream, increment uint32) {
	c.out = append(c.out, 0, 0, 4, frameWindowUpdate, 0)
	c.out = binary.BigEndian.AppendUint32(c.out, stream)
	c.out = binary.BigEndian.AppendUint32(c.out, increment)
}

func putFrameLength(b []byte, n int) {
	b[0], b[1], b[2] = byte(n>>16), byte(n>>8), byte(n)
}
