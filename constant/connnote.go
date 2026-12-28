package constant

import (
	"context"
	"sync/atomic"
)

var connSeq atomic.Int64

// ConnStage is how far the connection of one transport that a node keeps for
// its streams got. The transport dials again when it has none.
type ConnStage struct {
	born   int64
	dialed atomic.Int64
	at     atomic.Int32
}

const (
	connStageUp = iota + 1
	connStageReady
)

func NewConnStage() *ConnStage {
	return &ConnStage{born: connSeq.Add(1)}
}

func (s *ConnStage) reach(stage int32) {
	if s == nil {
		return
	}
	for at := s.at.Load(); at < stage; at = s.at.Load() {
		if s.at.CompareAndSwap(at, stage) {
			return
		}
	}
}

func (s *ConnStage) Dial() {
	if s != nil {
		s.dialed.Store(connSeq.Add(1))
	}
}

func (s *ConnStage) Up()    { s.reach(connStageUp) }
func (s *ConnStage) Ready() { s.reach(connStageReady) }

// ConnNote is told which connection the stream opened with its context went
// over.
type ConnNote struct {
	since int64
	stage atomic.Pointer[ConnStage]
}

type connNoteKey struct{}

func WithConnNote(ctx context.Context) (context.Context, *ConnNote) {
	note := &ConnNote{since: connSeq.Load()}
	return context.WithValue(ctx, connNoteKey{}, note), note
}

// WithoutConnNote is for a node that cannot tell how far its connections get.
func WithoutConnNote(ctx context.Context) context.Context {
	if ctx.Value(connNoteKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, connNoteKey{}, (*ConnNote)(nil))
}

func NoteConn(ctx context.Context, stage *ConnStage) {
	if note, _ := ctx.Value(connNoteKey{}).(*ConnNote); note != nil {
		note.stage.Store(stage)
	}
}

// Tell says for the log what became of the new connection the stream was to
// get, empty if that is not known. retired is what RetireConns of the node
// reported after the note was made.
func (n *ConnNote) Tell(retired bool) string {
	if n == nil {
		return ""
	}
	stage := n.stage.Load()
	switch {
	case stage == nil:
		return ""
	case stage.born > n.since:
	case retired:
		return ""
	case stage.dialed.Load() <= n.since:
		return "новое соединение не открыто: достигнут предел отложенных"
	case stage.at.Load() == connStageReady:
		// Reached by the connection the transport had before.
		return ""
	}
	switch stage.at.Load() {
	case connStageReady:
		return "новое соединение открыто"
	case connStageUp:
		return "новое соединение: рукопожатие не завершено"
	}
	return "новое соединение: TCP до узла не установлен"
}
