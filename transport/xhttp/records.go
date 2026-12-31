package xhttp

import (
	"io"

	tlsC "github.com/metacubex/mihomo/component/tls"
	"github.com/metacubex/mihomo/transport/h2dial"

	"github.com/metacubex/http"
)

// maxFrameData вместе с заголовком кадра HTTP/2 занимает ровно одну запись TLS.
const maxFrameData = tlsC.MaxRecord - 9

type recordBody struct {
	io.ReadCloser
}

func (b recordBody) Read(p []byte) (int, error) {
	if len(p) > maxFrameData {
		p = p[:maxFrameData]
	}
	return b.ReadCloser.Read(p)
}

func fitRecords(req *http.Request) *http.Request {
	if req.Body == nil || req.Body == http.NoBody {
		return req
	}
	req.Body = recordBody{req.Body}
	if getBody := req.GetBody; getBody != nil {
		req.GetBody = func() (io.ReadCloser, error) {
			body, err := getBody()
			if err != nil {
				return nil, err
			}
			return recordBody{body}, nil
		}
	}
	return req
}

// h2Transport шлёт тела запросов по размеру записей TLS.
type h2Transport struct {
	*h2dial.Transport
}

func (t *h2Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.Transport.RoundTrip(fitRecords(req.WithContext(req.Context())))
}

// CoalesceDials оборачивает фабрику так, что у её HTTP/2-транспортов dial'ы
// склеены. Остальные проходят как есть: в HTTP/1.1 соединение на запрос
// задумано, а http3.Transport склеивает dial'ы сам.
func CoalesceDials(mk TransportMaker) TransportMaker {
	if mk == nil {
		return nil
	}
	return func() http.RoundTripper {
		rt := mk()
		t, ok := rt.(*http.Transport)
		if !ok || t.DialTLSContext == nil || t.Protocols == nil || !t.Protocols.UnencryptedHTTP2() {
			return rt
		}
		return &h2Transport{h2dial.Coalesce(t)}
	}
}

func (c *Conn) WriterMTU() int {
	return c.mtu
}
