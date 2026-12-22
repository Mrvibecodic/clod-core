package gun

import (
	"encoding/binary"
	"net"

	"github.com/metacubex/randv2"
)

const (
	clientPrefaceLen = len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	frameHeaderLen   = 9
	windowUpdateLen  = frameHeaderLen + 4

	frameHeaders      = 0x1
	frameRSTStream    = 0x3
	frameWindowUpdate = 0x8

	flagPadded = 0x8

	streamWindow     = 4 << 20
	streamWindowStep = 256 << 10
	connWindowStep   = 4 << 20
	maxHeldWindows   = 1024

	minHeadersPadding = 190
	maxHeadersPadding = 255
	maxPaddedHeaders  = 16384 - 1 - maxHeadersPadding
)

type frameConn struct {
	net.Conn
	skip    int
	padding int
	padded  bool
	head    [windowUpdateLen]byte
	filled  int
	held    map[uint32]uint32
	out     []byte
}

func newFrameConn(conn net.Conn) *frameConn {
	return &frameConn{Conn: conn, skip: clientPrefaceLen, held: make(map[uint32]uint32)}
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
	if _, err := c.Conn.Write(c.out); err != nil {
		return 0, err
	}
	return total, nil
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
	case frameHeaders:
		if !c.padded && c.head[4]&flagPadded == 0 && length <= maxPaddedHeaders {
			c.padded = true
			c.padding = minHeadersPadding + randv2.IntN(maxHeadersPadding-minHeadersPadding+1)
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

func (c *frameConn) endFrame() {
	if c.skip == 0 && c.padding > 0 {
		c.out = append(c.out, make([]byte, c.padding)...)
		c.padding = 0
	}
}

func (c *frameConn) hold(stream, increment uint32) {
	step := uint32(streamWindowStep)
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
