package constant

import (
	"context"
	"testing"
)

func TestConnNoteTell(t *testing.T) {
	const (
		limit     = "новое соединение не открыто: достигнут предел отложенных"
		noTCP     = "новое соединение: TCP до узла не установлен"
		handshake = "новое соединение: рукопожатие не завершено"
		open      = "новое соединение открыто"
	)
	dial := func(s *ConnStage) { s.Dial() }
	up := func(s *ConnStage) { s.Dial(); s.Up() }
	ready := func(s *ConnStage) { s.Dial(); s.Up(); s.Ready() }
	nothing := func(*ConnStage) {}
	for _, tc := range []struct {
		name          string
		before, after func(*ConnStage)
		retired       bool
		want          string
	}{
		{"new, dialing", nil, dial, true, noTCP},
		{"new, TCP up", nil, up, true, handshake},
		{"new, open", nil, ready, true, open},
		{"new, nothing was there to set aside", nil, up, false, handshake},
		{"kept at the limit", ready, nothing, false, limit},
		{"kept at the limit, still dialing", dial, nothing, false, limit},
		{"at the limit, never open, dials again", up, dial, false, handshake},
		{"at the limit, was open, dials again", ready, dial, false, ""},
		{"set aside after the stream took it", ready, nothing, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stage *ConnStage
			if tc.before != nil {
				stage = NewConnStage()
				tc.before(stage)
			}
			ctx, note := WithConnNote(context.Background())
			if stage == nil {
				stage = NewConnStage()
			}
			NoteConn(ctx, stage)
			tc.after(stage)
			if got := note.Tell(tc.retired); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}

	ctx, note := WithConnNote(context.Background())
	NoteConn(WithoutConnNote(ctx), NewConnStage())
	if got := note.Tell(false); got != "" {
		t.Fatalf("a node that cannot tell: got %q", got)
	}
	if got := (*ConnNote)(nil).Tell(false); got != "" {
		t.Fatalf("no note: got %q", got)
	}
}
