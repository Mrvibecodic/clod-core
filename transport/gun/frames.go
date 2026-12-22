package gun

import (
	"encoding/binary"
	"net"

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
	frameWindowUpdate = 0x8

	flagEndStream = 0x1
	flagPadded    = 0x8

	streamWindow     = 4 << 20
	streamWindowStep = 256 << 10
	connWindowStep   = 4 << 20
	DefaultWindow    = streamWindow + streamWindowStep
	maxHeldWindows   = 1024

	minFirstPadding   = 190
	minHeadersPadding = 40
	maxHeadersPadding = 255
	maxPaddedHeaders  = 16384 - 1 - maxHeadersPadding

	paddedRecords    = 8
	maxRecordPadding = 255

	maxHunk = tlsC.MaxRecord - frameHeaderLen - 5 - 1 - 2
)

type frameConn struct {
	net.Conn
	skip    int
	padding int
	padded  bool
	plain   bool
	step    uint32
	head    [windowUpdateLen]byte
	filled  int
	held    map[uint32]uint32
	out     []byte

	records *tlsC.RecordWriter
	short   map[uint32]int
	pad     bool
}

func newFrameConn(conn net.Conn) *frameConn {
	return &frameConn{
		Conn:    conn,
		skip:    clientPrefaceLen,
		step:    streamWindowStep,
		held:    make(map[uint32]uint32),
		records: tlsC.NewRecordWriter(conn),
		short:   make(map[uint32]int),
	}
}

// NewWindowConn копит WINDOW_UPDATE и отдаёт их одним кадром на 1/16 окна, но не
// реже чем на 256 КБ. Остальные кадры проходят без изменений.
func NewWindowConn(conn net.Conn, window int) net.Conn {
	if window == 0 {
		window = streamWindow
	}
	step := window / 16
	if step > streamWindowStep {
		step = streamWindowStep
	}
	return &frameConn{
		Conn:  conn,
		plain: true,
		skip:  clientPrefaceLen,
		step:  uint32(step),
		held:  make(map[uint32]uint32),
	}
}

func (c *frameConn) NetConn() net.Conn {
	if conn, ok := c.Conn.(interface{ NetConn() net.Conn }); ok {
		return conn.NetConn()
	}
	return nil
}

func (c *frameConn) Write(b []byte) (int, error) {
	total := len(b)
	if c.padding == 0 && c.skip >= total {
		n, err := c.Conn.Write(b)
		c.skip -= n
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
			c.frame()
		}
	}
	if len(c.out) == 0 {
		return total, nil
	}
	if err := c.send(); err != nil {
		return 0, err
	}
	return total, nil
}

func (c *frameConn) send() (err error) {
	pad := c.pad
	c.pad = false
	if pad && c.records != nil && len(c.out)+maxRecordPadding <= tlsC.MaxRecord {
		_, err = c.records.WriteRecord(c.out, randv2.IntN(maxRecordPadding+1))
	} else {
		_, err = c.Conn.Write(c.out)
	}
	return
}

func (c *frameConn) frame() {
	length := int(c.head[0])<<16 | int(c.head[1])<<8 | int(c.head[2])
	stream := binary.BigEndian.Uint32(c.head[5:]) & 0x7fffffff
	switch c.head[3] {
	case frameWindowUpdate:
		if c.filled == windowUpdateLen {
			c.filled = 0
			c.hold(stream, binary.BigEndian.Uint32(c.head[frameHeaderLen:])&0x7fffffff)
		}
		return
	case frameRSTStream:
		delete(c.held, stream)
		delete(c.short, stream)
	case frameData:
		if !c.plain {
			c.data(stream, length)
		}
	case frameHeaders:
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
}

func (c *frameConn) data(stream uint32, length int) {
	if length > 0 && length+maxRecordPadding <= tlsC.MaxRecord && c.short[stream] < paddedRecords {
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

func (c *frameConn) hold(stream, increment uint32) {
	step := c.step
	if stream == 0 {
		step = connWindowStep
	}
	c.held[stream] += increment
	if c.held[stream] >= step {
		c.release(stream)
	}
	if len(c.held) > maxHeldWindows {
		for stream := range c.held {
			c.release(stream)
		}
	}
}

func (c *frameConn) release(stream uint32) {
	c.out = append(c.out, 0, 0, 4, frameWindowUpdate, 0)
	c.out = binary.BigEndian.AppendUint32(c.out, stream)
	c.out = binary.BigEndian.AppendUint32(c.out, c.held[stream])
	delete(c.held, stream)
}

func putFrameLength(b []byte, n int) {
	b[0], b[1], b[2] = byte(n>>16), byte(n>>8), byte(n)
}
