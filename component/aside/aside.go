// Package aside counts the connections a client no longer hands out, whose
// streams go on until they end.
package aside

import (
	"sync"
	"time"
)

// Limit is how many connections set aside a client keeps open at most.
// A node slow under load would have one set aside on every check, and long
// streams keep each of them open: past the limit nothing more is set aside.
const Limit = 2

// Grace is how long a connection that works stays open after its last
// stream: closing it drops what that stream has yet to send.
var Grace = 15 * time.Second

// Step is how often a connection set aside is looked at.
var Step = time.Second

// Set is the connections one client has set aside and not yet closed. The
// value is true for the stuck ones, which are counted apart: a stuck
// connection must be left even beside ones that work.
type Set[T comparable] struct {
	mu    sync.Mutex
	conns map[T]bool
}

func (s *Set[T]) Len(stuck bool) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, each := range s.conns {
		if each == stuck {
			n++
		}
	}
	return n
}

// Full reports whether the stuck connections of a client, busy of them with
// streams, are to stay in use: ones set aside before are still open, and
// together they would go past Limit. A pool as large as the server asks for is
// set aside whole once.
func (s *Set[T]) Full(busy int) bool {
	n := s.Len(true)
	return n > 0 && n+busy > Limit
}

// Add counts each of conns until closeIdle returns: it closes the connection
// once that has carried nothing for grace, looking every step.
func (s *Set[T]) Add(stuck bool, closeIdle func(conn T, step, grace time.Duration), conns ...T) {
	step, grace := Step, Grace
	if stuck {
		grace = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns == nil {
		s.conns = map[T]bool{}
	}
	for _, conn := range conns {
		s.conns[conn] = stuck
		go func(conn T) {
			closeIdle(conn, step, grace)
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}(conn)
	}
}

// Close closes the connections, whatever they still carry, and leaves none
// counted.
func (s *Set[T]) Close(closeConn func(T)) {
	s.mu.Lock()
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()
	for conn := range conns {
		closeConn(conn)
	}
}
