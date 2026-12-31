//go:build go1.25

package gun

import (
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	tlsC "github.com/metacubex/mihomo/component/tls"

	"golang.org/x/net/http2"
)

// writes хранит каждую запись отдельно: одна запись — одна запись TLS.
type writes struct {
	net.Conn
	all [][]byte
}

func (c *writes) Write(b []byte) (int, error) {
	c.all = append(c.all, slices.Clone(b))
	return len(b), nil
}

func opened(t *testing.T, window int, browser string) (*writes, net.Conn, *http2.Framer) {
	t.Helper()
	raw := &writes{}
	conn := NewWindowConn(raw, window, browser)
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

// Столько подтверждений браузеры шлют за загрузку 20 МБ.
func TestUpdatesOfADownload(t *testing.T) {
	const size, chunk = 20 << 20, 16 << 10
	for browser, want := range map[string]int{tlsC.Chrome: 6 + 2, tlsC.Firefox: 5 + 5, tlsC.Safari: 41 + 4} {
		raw, _, f := opened(t, 0, browser)
		for range size / chunk {
			f.WriteWindowUpdate(0, chunk)
			f.WriteWindowUpdate(1, chunk)
		}
		if got := len(raw.all); got < want-1 || got > want {
			t.Errorf("%s: got %d records, want %d", browser, got, want)
		}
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
	steps := stepsOf(tlsC.Chrome)
	raw, conn, _ := opened(t, 0, tlsC.Chrome)
	both := clientFrames(t, func(f *http2.Framer) {
		f.WriteWindowUpdate(0, steps.conn)
		f.WriteWindowUpdate(1, steps.stream)
	})[clientPrefaceLen:]
	conn.Write(both)
	if len(raw.all) != 2 || len(raw.all[0]) != windowUpdateLen || len(raw.all[1]) != windowUpdateLen {
		t.Fatalf("got %v", raw.all)
	}
}

func TestLateUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for browser, want := range map[string]int{tlsC.Chrome: 1, tlsC.Firefox: 0} {
			raw, _, f := opened(t, 0, browser)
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
