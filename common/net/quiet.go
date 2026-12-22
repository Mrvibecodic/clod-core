package net

import (
	"reflect"
	"sync/atomic"
	"syscall"
	"unsafe"

	"github.com/metacubex/sing/common/network"
	utls "github.com/metacubex/utls"
)

// quietCalls прибавляется к activeCall. Пока счётчик не ноль, Close считает,
// что идёт запись, и закрывает сокет сразу, без close_notify.
const quietCalls = 1 << 24

var tlsCallsOffset = func() uintptr {
	calls, ok := reflect.TypeOf((*utls.Conn)(nil)).Elem().FieldByName("activeCall")
	if !ok || calls.Type != reflect.TypeOf(atomic.Int32{}) {
		return 0
	}
	return calls.Offset
}()

func TLSCalls(conn *utls.Conn) *atomic.Int32 {
	if tlsCallsOffset == 0 {
		return nil
	}
	return (*atomic.Int32)(unsafe.Add(unsafe.Pointer(conn), tlsCallsOffset))
}

// QuietClose закрывает соединение без прощальной записи TLS, как Chrome.
func QuietClose(conn *utls.UConn) {
	if calls := TLSCalls(conn.Conn); calls != nil {
		calls.Add(quietCalls)
	}
}

// halfClose заканчивает отправку. Без close_notify сервер узнаёт об этом по FIN,
// поэтому он годится, только когда под TLS сам TCP: внутри другого прокси FIN
// закрыл бы внешний туннель вместе с ответом.
func halfClose(conn network.WriteCloser) error {
	if tlsConn, ok := conn.(*utls.UConn); ok {
		if calls := TLSCalls(tlsConn.Conn); calls != nil && calls.Load() >= quietCalls {
			if raw, ok := tlsConn.NetConn().(interface {
				network.WriteCloser
				syscall.Conn
			}); ok {
				return raw.CloseWrite()
			}
		}
	}
	return conn.CloseWrite()
}
