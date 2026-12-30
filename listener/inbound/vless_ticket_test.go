package inbound_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"
	"github.com/metacubex/mihomo/transport/vless/encryption"

	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// tlsEchoTunnel is a TLS 1.3 site that returns what it gets.
type tlsEchoTunnel struct{}

func (tlsEchoTunnel) HandleTCPConn(conn net.Conn, _ *C.Metadata) {
	site := tls.Server(conn, tlsConfig)
	defer site.Close()
	_, _ = io.Copy(site, site)
}

func (tlsEchoTunnel) HandleUDPPacket(packet C.UDPPacket, _ *C.Metadata) { packet.Drop() }
func (tlsEchoTunnel) NatTable() C.NatTable                              { return nil }

func tlsEcho(out C.ProxyAdapter, size int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := out.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: remoteAddr, DstPort: 443})
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	site := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
	data, got := make([]byte, size), make([]byte, size)
	_, _ = rand.Read(data)
	written := make(chan error, 1)
	if err = site.Handshake(); err != nil {
		return err
	}
	go func() {
		_, err := site.Write(data)
		written <- err
	}()
	if _, err = io.ReadFull(site, got); err != nil {
		return err
	}
	if !bytes.Equal(got, data) {
		return fmt.Errorf("the data has changed")
	}
	return <-written
}

// A restarted server knows no tickets; the requests must not notice.
func TestVlessEncryptionServerRestart(t *testing.T) {
	private, public, _, err := encryption.GenX25519("")
	require.NoError(t, err)
	for name, set := range map[string]func(*inbound.VlessOption, *outbound.VlessOption){
		"tcp": func(*inbound.VlessOption, *outbound.VlessOption) {},
		"vision": func(_ *inbound.VlessOption, out *outbound.VlessOption) {
			out.Flow = "xtls-rprx-vision"
		},
		"vision tls": func(in *inbound.VlessOption, out *outbound.VlessOption) {
			in.Certificate, in.PrivateKey = tlsCertificate, tlsPrivateKey
			out.TLS, out.Fingerprint, out.Flow = true, tlsFingerprint, "xtls-rprx-vision"
		},
		"ws": func(in *inbound.VlessOption, out *outbound.VlessOption) {
			in.WsPath = "/ws"
			out.Network, out.WSOpts = "ws", outbound.WSOptions{Path: "/ws"}
		},
		"xhttp": func(in *inbound.VlessOption, out *outbound.VlessOption) {
			in.XHTTPConfig = inbound.XHTTPConfig{Path: "/x", Host: "example.com"}
			out.Network, out.XHTTPOpts = "xhttp", outbound.XHTTPOptions{Path: "/x", Host: "example.com"}
		},
	} {
		for _, mode := range []string{"native", "random"} {
			t.Run(name+" "+mode, func(t *testing.T) {
				option := inbound.VlessOption{
					BaseOption: inbound.BaseOption{NameStr: "in", Listen: "127.0.0.1", Port: "0"},
					Users:      []inbound.VlessUser{{Username: "test", UUID: userUUID, Flow: "xtls-rprx-vision"}},
					Decryption: "mlkem768x25519plus." + mode + ".600s." + private,
				}
				node := outbound.VlessOption{
					BasicOption: outbound.BasicOption{DialerForAPI: dialer.NewDialer()},
					Name:        "out", Server: "127.0.0.1", UUID: userUUID,
					Encryption: "mlkem768x25519plus." + mode + ".0rtt." + public,
				}
				set(&option, &node)
				var in *inbound.Vless
				start := func() {
					option := option
					var err error
					in, err = inbound.NewVless(&option)
					require.NoError(t, err)
					require.NoError(t, in.Listen(tlsEchoTunnel{}))
				}
				start()
				defer func() { _ = in.Close() }()
				addr := netip.MustParseAddrPort(in.Address())
				option.Port, node.Port = strconv.Itoa(int(addr.Port())), int(addr.Port())
				out, err := outbound.NewVless(node)
				require.NoError(t, err)
				defer out.Close()

				require.NoError(t, tlsEcho(out, 1000))
				require.NoError(t, tlsEcho(out, 1<<20), "with a ticket")
				for i := 0; i < 5; i++ {
					require.NoError(t, in.Close())
					start()
					require.NoError(t, tlsEcho(out, 1<<20), "after restart %d", i)
				}
			})
		}
	}
}
