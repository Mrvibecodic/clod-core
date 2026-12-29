package constant

var moveConns func()

// SetMoveConns is set by the tunnel, which knows the nodes.
func SetMoveConns(fn func()) {
	moveConns = fn
}

// MoveConns has the nodes that keep connections open their next streams over
// new ones: the device's default interface is another one, and a connection
// stays on the interface it was opened over.
func MoveConns() {
	if moveConns != nil {
		moveConns()
	}
}
