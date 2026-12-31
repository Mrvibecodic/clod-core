package xhttp

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// Downloads nobody reads must not stop the others of the same connection.
func TestH3StoppedDownloadsLeaveRoom(t *testing.T) {
	certificate, privateKey, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	require.NoError(t, err)
	pair, err := tls.X509KeyPair([]byte(certificate), []byte(privateKey))
	require.NoError(t, err)
	socket, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer socket.Close()
	server := &http3.Server{
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{pair}}),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			block := make([]byte, 32<<10)
			for {
				if _, err := w.Write(block); err != nil {
					return
				}
			}
		}),
	}
	defer server.Close()
	go server.Serve(socket)

	transport := NewTransport(nil, nil, func(ctx context.Context, cfg *quic.Config) (*quic.Conn, error) {
		return quic.DialAddr(ctx, socket.LocalAddr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h3"}}, cfg)
	}, []string{"h3"}, 0, 0, "", nil)
	defer transport.(io.Closer).Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	read := func(size int64) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/", nil)
		require.NoError(t, err)
		resp, err := transport.RoundTrip(req)
		if err != nil {
			return err
		}
		t.Cleanup(func() { resp.Body.Close() })
		_, err = io.CopyN(io.Discard, resp.Body, size)
		return err
	}
	const stopped = 12
	for i := 0; i < stopped; i++ {
		require.NoError(t, read(8<<20), "download %d", i)
	}
	require.NoError(t, read(20<<20), "next to %d stopped downloads", stopped)
}
