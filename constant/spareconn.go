package constant

import "context"

// SpareConn is a new connection a node opened beside the one its streams use,
// to find out which is quicker. Take or Drop ends it.
type SpareConn interface {
	// Kept has the streams dialed with the returned context go over the
	// connection in use, Spare over the new one.
	Kept(ctx context.Context) context.Context
	Spare(ctx context.Context) context.Context
	// Take puts the new connection in the place of the one in use, whose
	// streams go on over it until they end. It reports false, and closes the
	// new one, when the one in use is gone already.
	Take() bool
	Drop()
}

type pinnedConnKey struct{}

// PinConn has the stream dialed with the returned context go over conn, which
// only the transport conn belongs to understands.
func PinConn(ctx context.Context, conn any) context.Context {
	return context.WithValue(ctx, pinnedConnKey{}, conn)
}

func PinnedConn(ctx context.Context) any {
	return ctx.Value(pinnedConnKey{})
}
