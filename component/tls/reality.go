package tls

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/ntp"

	"github.com/metacubex/http"
	"github.com/metacubex/randv2"
	utls "github.com/metacubex/utls"
	"golang.org/x/crypto/hkdf"
)

const RealityMaxShortIDLen = 8

type RealityConfig struct {
	PublicKey *ecdh.PublicKey
	ShortID   [RealityMaxShortIDLen]byte

	SupportX25519MLKEM768 bool

	Psk bool
}

func GetRealityConn(ctx context.Context, conn net.Conn, fingerprint UClientHelloID, serverName string, realityConfig *RealityConfig) (net.Conn, error) {
	c, err := getRealityConnOnce(ctx, conn, fingerprint, serverName, realityConfig)
	var failed ticketFailure
	if err == nil || !errors.As(err, &failed) {
		return c, err
	}
	r := redialFrom(ctx)
	if r == nil || ctx.Err() != nil {
		return nil, err
	}
	log.Infoln("[REALITY] the server did not take the ticket, dialing again with a full handshake: %v", err)
	again, err := r.dial(ctx)
	if err != nil {
		return nil, fmt.Errorf("REALITY: dialing again after a failed ticket: %w", err)
	}
	// Another address of the server may have a ticket of its own: no redial, no
	// ticket.
	c, err = getRealityConnOnce(WithRedial(ctx, r.addr, nil), again, fingerprint, serverName, realityConfig)
	if err != nil {
		_ = again.Close()
		return nil, err
	}
	return c, nil
}

func getRealityConnOnce(ctx context.Context, conn net.Conn, fingerprint UClientHelloID, serverName string, realityConfig *RealityConfig) (net.Conn, error) {
	var ticketsKey string
	var session *utls.ClientSessionState
	asksTickets := realityConfig.Psk && resumesSessions(fingerprint)
	if asksTickets {
		ticketsKey = ticketKey(ctx, conn, serverName, realityConfig, fingerprint)
		if r := redialFrom(ctx); r != nil && r.dial != nil {
			session = tickets.offer(ticketsKey)
		}
	}
	for retry := 0; ; retry++ {
		verifier := &realityVerifier{
			serverName: serverName,
		}
		uConfig := &utls.Config{
			Time:                   ntp.Now,
			ServerName:             serverName,
			InsecureSkipVerify:     true,
			SessionTicketsDisabled: true,
			VerifyConnection:       verifier.VerifyConnection,

			DynamicRecordSizingDisabled: true,
		}
		var cache *connTickets
		if asksTickets {
			cache = &connTickets{key: ticketsKey, verifier: verifier, session: session}
			uConfig.SessionTicketsDisabled = false
			uConfig.ClientSessionCache = cache
			uConfig.OmitEmptyPsk = true
			uConfig.AlwaysIncludePSK = true
			uConfig.InsecureSkipTimeVerify = true
		}

		uConn := uClientOffering(conn, uConfig, fingerprint, session)
		verifier.UConn = uConn
		err := uConn.BuildHandshakeState()
		if err != nil {
			return nil, err
		}
		if session != nil && offeredPSK(uConn) == nil {
			uConn = UClient(conn, uConfig, fingerprint)
			verifier.UConn = uConn
			if err = uConn.BuildHandshakeState(); err != nil {
				return nil, err
			}
		}

		if !realityConfig.SupportX25519MLKEM768 { // for X25519MLKEM768 does not work properly with the old reality server
			err = BuildRemovedX25519MLKEM768HandshakeState(uConn)
			if err != nil {
				return nil, err
			}
		}

		QuietClose(uConn, fingerprint)

		hello := uConn.HandshakeState.Hello
		rawSessionID := hello.Raw[39 : 39+32] // the location of session ID
		for i := range rawSessionID {         // https://github.com/golang/go/issues/5373
			rawSessionID[i] = 0
		}

		binary.BigEndian.PutUint64(hello.SessionId, uint64(ntp.Now().Unix()))

		copy(hello.SessionId[8:], realityConfig.ShortID[:])
		hello.SessionId[0] = 1
		hello.SessionId[1] = 8
		hello.SessionId[2] = 2
		if asksTickets {
			hello.SessionId[3] = realityTicketsFlag
		}

		//log.Debugln("REALITY hello.sessionId[:16]: %v", hello.SessionId[:16])

		keyShareKeys := uConn.HandshakeState.State13.KeyShareKeys
		if keyShareKeys == nil {
			// WTF???
			if retry > 2 {
				return nil, errors.New("nil keyShareKeys")
			}
			continue // retry
		}
		ecdheKey := keyShareKeys.Ecdhe
		if ecdheKey == nil {
			ecdheKey = keyShareKeys.MlkemEcdhe
		}
		if ecdheKey == nil {
			// WTF???
			if retry > 2 {
				return nil, errors.New("nil ecdheKey")
			}
			continue // retry
		}
		authKey, err := ecdheKey.ECDH(realityConfig.PublicKey)
		if err != nil {
			return nil, err
		}
		if authKey == nil {
			return nil, errors.New("nil auth_key")
		}
		verifier.authKey = authKey
		_, err = hkdf.New(sha256.New, authKey, hello.Random[:20], []byte("REALITY")).Read(authKey)
		if err != nil {
			return nil, err
		}
		aesBlock, _ := aes.NewCipher(authKey)
		aeadCipher, _ := cipher.NewGCM(aesBlock)
		aad := hello.Raw
		psk := offeredPSK(uConn)
		if psk != nil {
			aad = pskAAD(hello.Raw, psk.Binders)
		}
		aeadCipher.Seal(hello.SessionId[:0], hello.Random[20:], hello.SessionId[:16], aad)
		copy(hello.Raw[39:], hello.SessionId)
		if psk != nil {
			if err := psk.PatchBuiltHello(hello); err != nil && err != io.EOF {
				return nil, fmt.Errorf("REALITY: failed to bind the ticket: %w", err)
			}
		}
		//log.Debugln("REALITY hello.sessionId: %v", hello.SessionId)
		//log.Debugln("REALITY uConn.AuthKey: %v", authKey)

		offered := psk != nil
		started := time.Now()
		err = uConn.HandshakeContext(ctx)
		if err != nil {
			if offered && ticketRefused(err, time.Since(started)) {
				tickets.fail(ticketsKey)
				_ = uConn.Close()
				return nil, ticketFailure{err}
			}
			return nil, err
		}

		resumed := uConn.ConnectionState().DidResume
		log.Debugln("REALITY Authentication: %v, AEAD: %T, resumed: %v", verifier.verified, aeadCipher, resumed)

		if !verifier.verified {
			if offered {
				tickets.fail(ticketsKey)
			} else if asksTickets {
				tickets.clear(ticketsKey)
			}
			go realityClientFallback(uConn, uConfig.ServerName, fingerprint)
			if offered {
				return nil, ticketFailure{errors.New("REALITY: the server answered the ticket with the target's certificate")}
			}
			return nil, errors.New("REALITY authentication failed")
		}

		return uConn, nil
	}
}

func realityClientFallback(uConn net.Conn, serverName string, fingerprint utls.ClientHelloID) {
	defer uConn.Close()
	// use h2c mode to disallow the net/http fallback to http1.1
	//
	// Note that this usage is only applicable to our own net/http fork.
	// The standard library also needs to mask the tls.Conn type for the conn returned by DialTLSContext
	// see: https://github.com/golang/go/issues/79293#issuecomment-4426393534
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	client := http.Client{
		Transport: &http.Transport{
			DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return uConn, nil
			},
			Protocols: protocols,
		},
	}
	request, err := http.NewRequest("GET", "https://"+serverName, nil)
	if err != nil {
		return
	}
	request.Header.Set("User-Agent", fingerprint.Client)
	request.AddCookie(&http.Cookie{Name: "padding", Value: strings.Repeat("0", randv2.IntN(32)+30)})
	response, err := client.Do(request)
	if err != nil {
		return
	}
	//_, _ = io.Copy(io.Discard, response.Body)
	time.Sleep(time.Duration(5+randv2.IntN(10)) * time.Second)
	response.Body.Close()
	client.CloseIdleConnections()
}

type realityVerifier struct {
	*utls.UConn
	serverName string
	authKey    []byte
	verified   bool
}

func (c *realityVerifier) VerifyConnection(state utls.ConnectionState) error {
	if state.DidResume {
		c.verified = true
		return nil
	}
	log.Debugln("REALITY localAddr: %v is using X25519MLKEM768 for TLS' communication: %v", c.RemoteAddr(), c.HandshakeState.ServerHello.ServerShare.Group == utls.X25519MLKEM768)
	certs := state.PeerCertificates
	if pub, ok := certs[0].PublicKey.(ed25519.PublicKey); ok {
		h := hmac.New(sha512.New, c.authKey)
		h.Write(pub)
		if bytes.Equal(h.Sum(nil), certs[0].Signature) {
			c.verified = true
			return nil
		}
	}
	opts := x509.VerifyOptions{
		DNSName:       c.serverName,
		Intermediates: x509.NewCertPool(),
		CurrentTime:   ntp.Now(),
	}
	for _, cert := range certs[1:] {
		opts.Intermediates.AddCert(cert)
	}
	if _, err := certs[0].Verify(opts); err != nil {
		return err
	}
	return nil
}
