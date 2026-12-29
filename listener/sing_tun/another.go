package sing_tun

import (
	"sync"

	C "github.com/metacubex/mihomo/constant"
)

var lastInterface struct {
	sync.Mutex
	name string
}

// moveConnsTo has the nodes leave the connections of the default interface
// seen last if name is another one. An interface that was lost and is back, or
// is seen first, is not another.
func moveConnsTo(name string) {
	lastInterface.Lock()
	before := lastInterface.name
	lastInterface.name = name
	lastInterface.Unlock()
	if before != "" && before != name {
		C.MoveConns()
	}
}
