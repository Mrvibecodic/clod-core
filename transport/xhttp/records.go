package xhttp

import (
	"io"

	tlsC "github.com/metacubex/mihomo/component/tls"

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

func (c *Conn) WriterMTU() int {
	return c.mtu
}
