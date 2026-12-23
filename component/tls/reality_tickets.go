package tls

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	utls "github.com/metacubex/utls"
	"golang.org/x/exp/slices"
)

const realityTicketsFlag = 1

const (
	ticketsPerServer = 2
	ticketServers    = 256
)

const ticketBackoff = 10 * time.Minute

var tickets = &ticketStore{sessions: make(map[string][]*utls.ClientSessionState)}

type ticketStore struct {
	sync.Mutex
	sessions map[string][]*utls.ClientSessionState
	failed   map[string]time.Time
}

func (s *ticketStore) offer(key string) *utls.ClientSessionState {
	s.Lock()
	if at, ok := s.failed[key]; ok {
		if time.Since(at) < ticketBackoff {
			s.Unlock()
			return nil
		}
		delete(s.failed, key)
	}
	s.Unlock()
	for {
		session := s.pop(key)
		if session == nil || usableTicket(session) {
			return session
		}
	}
}

var usableTicket = usable

func usable(session *utls.ClientSessionState) bool {
	_, state, err := session.ResumptionState()
	if err != nil || state == nil {
		return false
	}
	b, err := state.Bytes()
	if err != nil || len(b) < 2+12 || binary.BigEndian.Uint16(b) != utls.VersionTLS13 {
		return false
	}
	useBy := time.Unix(int64(binary.BigEndian.Uint64(b[len(b)-12:])), 0)
	return time.Now().Before(useBy)
}

func (s *ticketStore) fail(key string) {
	s.Lock()
	defer s.Unlock()
	delete(s.sessions, key)
	if s.failed == nil {
		s.failed = make(map[string]time.Time)
	}
	now := time.Now()
	if _, exists := s.failed[key]; !exists && len(s.failed) >= ticketServers {
		for name, failedAt := range s.failed {
			if now.Sub(failedAt) >= ticketBackoff {
				delete(s.failed, name)
			}
		}
	}
	if _, exists := s.failed[key]; !exists && len(s.failed) >= ticketServers {
		var oldest string
		var earliest time.Time
		for name, failedAt := range s.failed {
			if earliest.IsZero() || failedAt.Before(earliest) {
				oldest, earliest = name, failedAt
			}
		}
		delete(s.failed, oldest)
		delete(s.sessions, oldest)
	}
	s.failed[key] = now
}

func (s *ticketStore) pop(key string) *utls.ClientSessionState {
	s.Lock()
	defer s.Unlock()
	list := s.sessions[key]
	if len(list) == 0 {
		return nil
	}
	session := list[len(list)-1]
	if len(list) == 1 {
		delete(s.sessions, key)
	} else {
		s.sessions[key] = list[:len(list)-1]
	}
	return session
}

func (s *ticketStore) push(key string, session *utls.ClientSessionState) {
	s.Lock()
	defer s.Unlock()
	list := s.sessions[key]
	if list == nil && len(s.sessions) >= ticketServers {
		for k := range s.sessions {
			delete(s.sessions, k)
			break
		}
	}
	list = append(list, session)
	if len(list) > ticketsPerServer {
		list = list[len(list)-ticketsPerServer:]
	}
	s.sessions[key] = list
}

func (s *ticketStore) clear(key string) {
	s.Lock()
	defer s.Unlock()
	delete(s.sessions, key)
}

type connTickets struct {
	key      string
	verifier *realityVerifier
	session  *utls.ClientSessionState
}

func (c *connTickets) Get(string) (*utls.ClientSessionState, bool) {
	session := c.session
	c.session = nil
	return session, session != nil
}

func (c *connTickets) Put(_ string, session *utls.ClientSessionState) {
	if session != nil && c.verifier.verified {
		tickets.push(c.key, session)
	}
}

func ticketKey(ctx context.Context, conn net.Conn, serverName string, config *RealityConfig, fingerprint UClientHelloID) string {
	addr := ""
	if r := redialFrom(ctx); r != nil && r.addr != "" {
		addr = r.addr
	} else if remote := conn.RemoteAddr(); remote != nil {
		addr = remote.String()
	}
	return addr + " " + serverName + " " + hex.EncodeToString(config.PublicKey.Bytes()) + " " +
		hex.EncodeToString(config.ShortID[:]) + " " + fingerprint.Client + "_" + fingerprint.Version
}

func resumesSessions(fingerprint UClientHelloID) bool {
	if strings.HasPrefix(fingerprint.Client, "Randomized") || fingerprint.Client == "" {
		return false
	}
	spec, err := fingerprintSpec(fingerprint)
	if err != nil {
		return false
	}
	hasModes, hasTicket, hasTLS13 := false, false, false
	for _, extension := range spec.Extensions {
		switch e := extension.(type) {
		case utls.PreSharedKeyExtension:
			return false
		case *utls.PSKKeyExchangeModesExtension:
			hasModes = true
		case utls.ISessionTicketExtension:
			hasTicket = true
		case *utls.SupportedVersionsExtension:
			hasTLS13 = slices.Contains(e.Versions, utls.VersionTLS13)
		}
	}
	return hasModes && hasTicket && hasTLS13
}

func offeredPSK(uConn *utls.UConn) *utls.UtlsPreSharedKeyExtension {
	for _, extension := range uConn.Extensions {
		if psk, ok := extension.(*utls.UtlsPreSharedKeyExtension); ok && len(psk.Identities) != 0 {
			return psk
		}
	}
	return nil
}

func pskAAD(raw []byte, binders [][]byte) []byte {
	n := 2
	for _, binder := range binders {
		n += 1 + len(binder)
	}
	aad := bytes.Clone(raw)
	if n <= len(aad) {
		for i := len(aad) - n; i < len(aad); i++ {
			aad[i] = 0
		}
	}
	return aad
}

func pskExtensionLen(session *utls.ClientSessionState) (int, bool) {
	ticket, state, err := session.ResumptionState()
	if err != nil || state == nil {
		return 0, false
	}
	b, err := state.Bytes()
	if err != nil || len(b) < 5 {
		return 0, false
	}
	binder := 32
	if uint16(b[3])<<8|uint16(b[4]) == utls.TLS_AES_256_GCM_SHA384 {
		binder = 48
	}
	return 4 + 2 + 2 + len(ticket) + 4 + 2 + 1 + binder, true
}

type redialKey struct{}

type redial struct {
	addr string
	dial func(context.Context) (net.Conn, error)
}

func WithRedial(ctx context.Context, addr string, dial func(context.Context) (net.Conn, error)) context.Context {
	return context.WithValue(ctx, redialKey{}, &redial{addr: addr, dial: dial})
}

func redialFrom(ctx context.Context) *redial {
	r, _ := ctx.Value(redialKey{}).(*redial)
	return r
}

type ticketFailure struct{ error }

func (f ticketFailure) Unwrap() error { return f.error }

const ticketSilence = time.Second

func ticketRefused(err error, waited time.Duration) bool {
	if errors.Is(err, context.Canceled) {
		return waited >= ticketSilence
	}
	for _, lost := range networkLost {
		if errors.Is(err, lost) {
			return false
		}
	}
	return true
}
