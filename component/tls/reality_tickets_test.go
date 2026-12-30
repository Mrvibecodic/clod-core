package tls

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/tls"
	utls "github.com/metacubex/utls"
	"golang.org/x/crypto/hkdf"
	"golang.org/x/exp/slices"
)

func freshTickets(t *testing.T) {
	t.Helper()
	saved := tickets
	tickets = &ticketStore{sessions: make(map[string][]*utls.ClientSessionState)}
	t.Cleanup(func() { tickets = saved })
}

type recordingCache struct{ session *utls.ClientSessionState }

func (c *recordingCache) Get(string) (*utls.ClientSessionState, bool) { return nil, false }
func (c *recordingCache) Put(_ string, session *utls.ClientSessionState) {
	if session != nil {
		c.session = session
	}
}

func helloTestTicket(t *testing.T) *utls.ClientSessionState {
	t.Helper()
	addr, roots := helloTestServer(t, tls.VersionTLS13)
	cache := &recordingCache{}
	helloTestDial(t, "chrome", addr, &utls.Config{ServerName: "example.com", RootCAs: roots, ClientSessionCache: cache}, (*UConn).BuildHandshakeState)
	if cache.session == nil {
		t.Fatal("the server issued no TLS 1.3 ticket")
	}
	return cache.session
}

const realityTestServerName = "target.test"

func realityTestHello(t *testing.T, name string, config *RealityConfig) ([]byte, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	got := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			got <- nil
			return
		}
		defer conn.Close()
		header := make([]byte, 5)
		if _, err = io.ReadFull(conn, header); err != nil {
			got <- nil
			return
		}
		body := make([]byte, binary.BigEndian.Uint16(header[3:]))
		if _, err = io.ReadFull(conn, body); err != nil {
			got <- nil
			return
		}
		got <- body
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	fingerprint, ok := GetFingerprint(name)
	if !ok {
		t.Fatalf("no fingerprint %q", name)
	}
	ctx := WithRedial(context.Background(), "stand", noRedial)
	_, err = getRealityConnOnce(ctx, conn, fingerprint, realityTestServerName, config)
	hello := <-got
	if hello == nil {
		t.Fatalf("%s: no hello", name)
	}
	return hello, err
}

func noRedial(context.Context) (net.Conn, error) { return nil, errors.New("no redial in this test") }

func realityTestConfig(t *testing.T, psk bool) (*RealityConfig, *ecdh.PrivateKey) {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	config := &RealityConfig{PublicKey: key.PublicKey(), SupportX25519MLKEM768: true, Psk: psk}
	config.ShortID[0] = 0xab
	return config, key
}

func realityTestTicketKey(t *testing.T, name string, config *RealityConfig) string {
	t.Helper()
	fingerprint, _ := GetFingerprint(name)
	return ticketKey(WithRedial(context.Background(), "stand", noRedial), nil, realityTestServerName, config, fingerprint)
}

func openRealitySessionID(t *testing.T, raw []byte, key *ecdh.PrivateKey) []byte {
	t.Helper()
	hello := parseHello(t, raw)
	var peer []byte
	for data := hello.extension(t, 0x0033)[2:]; len(data) > 0; {
		group, n := binary.BigEndian.Uint16(data), int(binary.BigEndian.Uint16(data[2:]))
		if group == 0x001d {
			peer = data[4 : 4+n]
		}
		data = data[4+n:]
	}
	public, err := ecdh.X25519().NewPublicKey(peer)
	if err != nil {
		t.Fatal(err)
	}
	authKey, err := key.ECDH(public)
	if err != nil {
		t.Fatal(err)
	}
	random := raw[6 : 6+32]
	if _, err = hkdf.New(sha256.New, authKey, random[:20], []byte("REALITY")).Read(authKey); err != nil {
		t.Fatal(err)
	}
	block, _ := aes.NewCipher(authKey)
	aead, _ := cipher.NewGCM(block)
	sealed := slices.Clone(raw[39 : 39+32])
	aad := slices.Clone(raw)
	for i := 39; i < 39+32; i++ {
		aad[i] = 0
	}
	if ids := hello.ids(); ids[len(ids)-1] == 0x0029 {
		psk := hello.extension(t, 0x0029)
		identities := int(binary.BigEndian.Uint16(psk))
		aad = pskAAD(aad, [][]byte{psk[2+identities+2+1:]})
	}
	plain, err := aead.Open(nil, random[20:], sealed, aad)
	if err != nil {
		t.Fatalf("the session ID does not open: %v", err)
	}
	return plain
}

var chromeGREASEECHLens = []int{42 + 128 + 16, 42 + 160 + 16, 42 + 192 + 16, 42 + 224 + 16}

func sameExtensionLen(name string, id uint16, a, b int) bool {
	if name != "firefox" && id == 0xfe0d {
		return slices.Contains(chromeGREASEECHLens, a) && slices.Contains(chromeGREASEECHLens, b)
	}
	return a == b
}

func extensionLens(hello parsedHello) map[uint16]int {
	lens := make(map[uint16]int)
	for _, ext := range hello.extensions {
		id := ext.id
		if isGREASE(id) {
			id = 0x0a0a
		}
		lens[id] += len(ext.data)
	}
	return lens
}

func TestRealityHelloWithoutTicketIsUnchangedByPsk(t *testing.T) {
	freshTickets(t)
	for _, name := range []string{"chrome", "firefox", "safari"} {
		for _, mlkem := range []bool{true, false} {
			off, offKey := realityTestConfig(t, false)
			on, onKey := realityTestConfig(t, true)
			off.SupportX25519MLKEM768, on.SupportX25519MLKEM768 = mlkem, mlkem
			rawOff, _ := realityTestHello(t, name, off)
			rawOn, _ := realityTestHello(t, name, on)
			helloOff, helloOn := parseHello(t, rawOff), parseHello(t, rawOn)
			lensOff, lensOn := extensionLens(helloOff), extensionLens(helloOn)
			if name != "chrome" && len(rawOff) != len(rawOn) ||
				len(rawOff)-lensOff[0xfe0d] != len(rawOn)-lensOn[0xfe0d] {
				t.Errorf("%s mlkem %v: hello %d bytes with psk, %d without", name, mlkem, len(rawOn), len(rawOff))
			}
			assertUint16s(t, name+" cipher suites", maskGREASE(helloOn.ciphers), maskGREASE(helloOff.ciphers))
			if len(lensOff) != len(lensOn) {
				t.Errorf("%s mlkem %v: extensions %v with psk, %v without", name, mlkem, lensOn, lensOff)
			}
			for id, n := range lensOff {
				if !sameExtensionLen(name, id, lensOn[id], n) {
					t.Errorf("%s mlkem %v: extension %#04x is %d bytes with psk, %d without", name, mlkem, id, lensOn[id], n)
				}
			}
			if slices.Contains(helloOn.ids(), 0x0029) {
				t.Errorf("%s mlkem %v: pre_shared_key without a ticket", name, mlkem)
			}
			plainOff, plainOn := openRealitySessionID(t, rawOff, offKey), openRealitySessionID(t, rawOn, onKey)
			wantFlag := byte(0)
			if name != "safari" {
				wantFlag = realityTicketsFlag
			}
			if plainOff[3] != 0 || plainOn[3] != wantFlag {
				t.Errorf("%s mlkem %v: reserved byte %d with psk, %d without", name, mlkem, plainOn[3], plainOff[3])
			}
			for _, plain := range [][]byte{plainOff, plainOn} {
				if plain[0] != 1 || plain[1] != 8 || plain[2] != 2 || plain[8] != 0xab {
					t.Errorf("%s mlkem %v: session ID %x", name, mlkem, plain)
				}
			}
		}
	}
}

func TestRealityHelloOffersTicketAsBrowser(t *testing.T) {
	session := helloTestTicket(t)
	pskLen, ok := pskExtensionLen(session)
	if !ok {
		t.Fatal("no length of pre_shared_key")
	}
	for _, name := range []string{"chrome", "firefox", "edge"} {
		for _, mlkem := range []bool{true, false} {
			freshTickets(t)
			config, key := realityTestConfig(t, true)
			config.SupportX25519MLKEM768 = mlkem
			freshRaw, _ := realityTestHello(t, name, config)
			tickets.push(realityTestTicketKey(t, name, config), session)
			raw, err := realityTestHello(t, name, config)
			var failed ticketFailure
			if !errors.As(err, &failed) {
				t.Errorf("%s mlkem %v: a server that closes on a ticket fails it as %v", name, mlkem, err)
			}
			fresh, hello := parseHello(t, freshRaw), parseHello(t, raw)
			ids := hello.ids()
			if ids[len(ids)-1] != 0x0029 {
				t.Fatalf("%s mlkem %v: pre_shared_key is not the last extension: %04x", name, mlkem, ids)
			}
			if n := 4 + len(hello.extension(t, 0x0029)); n != pskLen {
				t.Errorf("%s mlkem %v: pre_shared_key %d bytes, want %d", name, mlkem, n, pskLen)
			}
			if !isGREASE(ids[0]) && name != "firefox" {
				t.Errorf("%s mlkem %v: the hello does not start with GREASE: %04x", name, mlkem, ids)
			}
			lensFresh, lens := extensionLens(fresh), extensionLens(hello)
			delete(lens, 0x0029)
			switch name {
			case "chrome", "edge":
				for id, n := range lensFresh {
					if !sameExtensionLen(name, id, lens[id], n) {
						t.Errorf("%s mlkem %v: extension %#04x is %d bytes, %d in the fresh hello", name, mlkem, id, lens[id], n)
					}
				}
			case "firefox":
				if _, ok := lens[0x0023]; ok {
					t.Errorf("firefox mlkem %v: session_ticket in the resumption hello", mlkem)
				}
				payload := (nssInnerHelloLen + nssServerNamePad + pskLen + 31) / 32 * 32
				if want := 42 + payload + 16; lens[0xfe0d] != want {
					t.Errorf("firefox mlkem %v: GREASE ECH %d bytes, want %d", mlkem, lens[0xfe0d], want)
				}
				if lensFresh[0xfe0d] != 42+224+16 {
					t.Errorf("firefox mlkem %v: fresh GREASE ECH %d bytes", mlkem, lensFresh[0xfe0d])
				}
				for id, n := range lensFresh {
					if id != 0x0023 && id != 0xfe0d && lens[id] != n {
						t.Errorf("firefox mlkem %v: extension %#04x is %d bytes, %d in the fresh hello", mlkem, id, lens[id], n)
					}
				}
			}
			plain := openRealitySessionID(t, raw, key)
			if plain[3] != realityTicketsFlag || plain[8] != 0xab {
				t.Errorf("%s mlkem %v: session ID %x", name, mlkem, plain)
			}
			if session := tickets.offer(realityTestTicketKey(t, name, config)); session != nil {
				t.Errorf("%s mlkem %v: a ticket offered after one failed", name, mlkem)
			}
		}
	}
}

func TestRealityTicketOnlyWithPskAndABrowser(t *testing.T) {
	session := helloTestTicket(t)
	for _, tc := range []struct {
		name string
		psk  bool
	}{{"chrome", false}, {"firefox", false}, {"safari", true}, {"randomized", true}} {
		freshTickets(t)
		config, key := realityTestConfig(t, tc.psk)
		ticketsKey := realityTestTicketKey(t, tc.name, config)
		tickets.push(ticketsKey, session)
		raw, _ := realityTestHello(t, tc.name, config)
		if slices.Contains(parseHello(t, raw).ids(), 0x0029) {
			t.Errorf("%s psk %v: the hello offers a ticket", tc.name, tc.psk)
		}
		if plain := openRealitySessionID(t, raw, key); plain[3] != 0 {
			t.Errorf("%s psk %v: the hello asks for tickets", tc.name, tc.psk)
		}
		if tickets.pop(ticketsKey) != session {
			t.Errorf("%s psk %v: the held ticket was taken", tc.name, tc.psk)
		}
	}
}

func TestRealityTicketNotOfferedWithoutRedial(t *testing.T) {
	session := helloTestTicket(t)
	freshTickets(t)
	config, _ := realityTestConfig(t, true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	got := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			got <- nil
			return
		}
		defer conn.Close()
		header := make([]byte, 5)
		_, _ = io.ReadFull(conn, header)
		body := make([]byte, binary.BigEndian.Uint16(header[3:]))
		_, _ = io.ReadFull(conn, body)
		got <- body
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fingerprint, _ := GetFingerprint("chrome")
	ticketsKey := ticketKey(context.Background(), conn, realityTestServerName, config, fingerprint)
	tickets.push(ticketsKey, session)
	_, _ = getRealityConnOnce(context.Background(), conn, fingerprint, realityTestServerName, config)
	if raw := <-got; raw == nil || slices.Contains(parseHello(t, raw).ids(), 0x0029) {
		t.Fatal("a ticket offered over a connection with no redial")
	}
	if tickets.pop(ticketsKey) != session {
		t.Fatal("the held ticket was taken")
	}
}

// The server's name may lead to several addresses, each with tickets of its own:
// after one is refused the handshake is a full one wherever it goes.
func TestRealityOffersNoTicketAfterARefusedOne(t *testing.T) {
	session := helloTestTicket(t)
	freshTickets(t)
	config, _ := realityTestConfig(t, true)
	fingerprint, _ := GetFingerprint("chrome")
	hellos := make(chan []byte, 2)
	dials := make([]func() net.Conn, 2)
	for i := range dials {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			header := make([]byte, 5)
			_, _ = io.ReadFull(conn, header)
			body := make([]byte, binary.BigEndian.Uint16(header[3:]))
			_, _ = io.ReadFull(conn, body)
			hellos <- body
		}()
		dials[i] = func() net.Conn {
			conn, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			tickets.push(ticketKey(context.Background(), conn, realityTestServerName, config, fingerprint), session)
			return conn
		}
	}
	conn := dials[0]()
	defer conn.Close()
	ctx := WithRedial(context.Background(), "", func(context.Context) (net.Conn, error) { return dials[1](), nil })
	_, _ = GetRealityConn(ctx, conn, fingerprint, realityTestServerName, config)
	if !slices.Contains(parseHello(t, <-hellos).ids(), 0x0029) {
		t.Fatal("no ticket in the first hello")
	}
	if slices.Contains(parseHello(t, <-hellos).ids(), 0x0029) {
		t.Fatal("a ticket again after a refused one")
	}
}

func TestResumedHandshakeIsVerified(t *testing.T) {
	verifier := &realityVerifier{}
	if err := verifier.VerifyConnection(utls.ConnectionState{DidResume: true}); err != nil || !verifier.verified {
		t.Fatalf("a resumed handshake: %v, verified %v", err, verifier.verified)
	}
}

func TestTicketStore(t *testing.T) {
	store := &ticketStore{sessions: make(map[string][]*utls.ClientSessionState)}
	a, b, c := &utls.ClientSessionState{}, &utls.ClientSessionState{}, &utls.ClientSessionState{}
	store.push("s", a)
	store.push("s", b)
	store.push("s", c)
	if got := store.offer("s"); got != c {
		t.Fatal("the latest ticket is not offered first")
	}
	if got := store.offer("s"); got != b {
		t.Fatal("the second ticket is not kept")
	}
	if got := store.offer("s"); got != nil {
		t.Fatal("more than two tickets kept, or one given twice")
	}
	store.push("s", a)
	store.push("other", b)
	store.fail("s")
	if store.offer("s") != nil {
		t.Fatal("a ticket offered to a server right after one failed there")
	}
	if store.offer("other") != b {
		t.Fatal("a failure on one server dropped another's tickets")
	}
	store.push("s", c)
	store.failed["s"] = time.Now().Add(-ticketBackoff - time.Second)
	if store.offer("s") != c {
		t.Fatal("no ticket offered once the backoff ended")
	}
}

func TestFailedServersAreBounded(t *testing.T) {
	store := &ticketStore{sessions: make(map[string][]*utls.ClientSessionState)}
	for i := 0; i < ticketServers+10; i++ {
		store.fail(strconv.Itoa(i))
	}
	if len(store.failed) != ticketServers || store.offer(strconv.Itoa(ticketServers+9)) != nil {
		t.Fatalf("%d servers kept", len(store.failed))
	}
	if _, kept := store.failed[strconv.Itoa(ticketServers+9)]; !kept {
		t.Fatal("the last one is not kept")
	}
}

// An expired ticket leaves the hello as it is without one.
func TestRealityHelloWithAnExpiredTicket(t *testing.T) {
	ticket, state, err := helloTestTicket(t).ResumptionState()
	if err != nil {
		t.Fatal(err)
	}
	b, err := state.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint64(b[len(b)-12:], uint64(time.Now().Add(-time.Minute).Unix()))
	expiredState, err := utls.ParseSessionState(b)
	if err != nil {
		t.Fatal(err)
	}
	expired, err := utls.NewResumptionState(ticket, expiredState)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"chrome", "firefox", "edge"} {
		for _, mlkem := range []bool{true, false} {
			freshTickets(t)
			config, _ := realityTestConfig(t, true)
			config.SupportX25519MLKEM768 = mlkem
			freshRaw, _ := realityTestHello(t, name, config)
			tickets.push(realityTestTicketKey(t, name, config), expired)
			raw, err := realityTestHello(t, name, config)
			if errors.As(err, new(ticketFailure)) {
				t.Errorf("%s mlkem %v: the failure is put down to the ticket: %v", name, mlkem, err)
			}
			lensFresh, lens := extensionLens(parseHello(t, freshRaw)), extensionLens(parseHello(t, raw))
			if len(lens) != len(lensFresh) {
				t.Errorf("%s mlkem %v: extensions %v, want %v", name, mlkem, lens, lensFresh)
			}
			for id, n := range lensFresh {
				if !sameExtensionLen(name, id, lens[id], n) {
					t.Errorf("%s mlkem %v: extension %#04x is %d bytes, want %d", name, mlkem, id, lens[id], n)
				}
			}
		}
	}
}

type failingConn struct {
	net.Conn
	err error
}

func (c failingConn) Read([]byte) (int, error) {
	return 0, &net.OpError{Op: "read", Net: "tcp", Err: c.err}
}

func TestRealityHandshakeErrors(t *testing.T) {
	session := helloTestTicket(t)
	fingerprint, _ := GetFingerprint("chrome")
	for _, test := range []struct {
		name    string
		err     error
		cancel  bool
		after   time.Duration
		refused bool
	}{
		{name: "cancel", cancel: true},
		{name: "late cancel", cancel: true, after: ticketSilence + 100*time.Millisecond, refused: true},
		{name: "network", err: os.NewSyscallError("read", networkLost[0])},
		{name: "reset", err: os.NewSyscallError("read", syscall.ECONNRESET), refused: true},
		{name: "timeout", err: os.NewSyscallError("read", syscall.ETIMEDOUT), refused: true},
		{name: "closed", err: net.ErrClosed, refused: true},
		{name: "eof", err: io.EOF, refused: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			freshTickets(t)
			config, _ := realityTestConfig(t, true)
			key := realityTestTicketKey(t, "chrome", config)
			tickets.push(key, session)
			tickets.push(key, session)
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			hello := make(chan struct{})
			go func() {
				_, _ = server.Read(make([]byte, 1))
				close(hello)
				_, _ = io.Copy(io.Discard, server)
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			conn := client
			if test.cancel {
				go func() {
					<-hello
					time.Sleep(test.after)
					cancel()
				}()
			} else {
				conn = failingConn{client, test.err}
			}
			redials := 0
			ctx = WithRedial(ctx, "stand", func(context.Context) (net.Conn, error) {
				redials++
				return nil, errors.New("no redial in this test")
			})
			if _, err := GetRealityConn(ctx, conn, fingerprint, realityTestServerName, config); err == nil {
				t.Fatal("no error")
			}
			if left := tickets.offer(key) != nil; left == test.refused {
				t.Errorf("kept: %v", left)
			}
			if (redials == 1) != (test.refused && !test.cancel) {
				t.Errorf("redials: %d", redials)
			}
		})
	}
}
