package tls

import (
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"unsafe"

	utls "github.com/metacubex/utls"
)

const (
	MaxRecord = 16384

	recordTypeApplicationData = 23
)

type recordHalf struct {
	sync.Mutex
	err error
}

var recordCalls = func() uintptr {
	calls, ok := reflect.TypeOf((*utls.Conn)(nil)).Elem().FieldByName("activeCall")
	if !ok || calls.Type != reflect.TypeOf(atomic.Int32{}) {
		return 0
	}
	return calls.Offset
}()

var recordOut = func() uintptr {
	out, ok := reflect.TypeOf((*utls.Conn)(nil)).Elem().FieldByName("out")
	if !ok || out.Type.Kind() != reflect.Struct || out.Type.NumField() < 2 {
		return 0
	}
	half := reflect.TypeOf(recordHalf{})
	for i := 0; i < half.NumField(); i++ {
		got, want := out.Type.Field(i), half.Field(i)
		if got.Type != want.Type || got.Offset != want.Offset {
			return 0
		}
	}
	return out.Offset
}()

//go:linkname writeRecordLocked github.com/metacubex/utls.(*Conn).writeRecordLocked
func writeRecordLocked(c *utls.Conn, typ uint8, data []byte) (int, error)

type RecordWriter struct {
	conn *utls.Conn
	buf  []byte
}

func NewRecordWriter(conn net.Conn) *RecordWriter {
	c, ok := conn.(*utls.UConn)
	if !ok || recordOut == 0 || recordCalls == 0 {
		return nil
	}
	if state := c.ConnectionState(); !state.HandshakeComplete || state.Version != utls.VersionTLS13 {
		return nil
	}
	return &RecordWriter{conn: c.Conn}
}

func (w *RecordWriter) WriteRecord(b []byte, padding int) (int, error) {
	if padding <= 0 || len(b) == 0 || len(b)+padding > MaxRecord {
		return w.conn.Write(b)
	}
	calls := (*atomic.Int32)(unsafe.Add(unsafe.Pointer(w.conn), recordCalls))
	for {
		x := calls.Load()
		if x&1 != 0 {
			return 0, net.ErrClosed
		}
		if calls.CompareAndSwap(x, x+2) {
			defer calls.Add(-2)
			break
		}
	}
	w.buf = append(append(w.buf[:0], b...), recordTypeApplicationData)
	w.buf = append(w.buf, make([]byte, padding-1)...)
	out := (*recordHalf)(unsafe.Add(unsafe.Pointer(w.conn), recordOut))
	out.Lock()
	defer out.Unlock()
	if out.err != nil {
		return 0, out.err
	}
	if _, err := writeRecordLocked(w.conn, 0, w.buf); err != nil {
		out.err = err
		return 0, err
	}
	return len(b), nil
}
