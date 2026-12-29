package sing_tun

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestConnectionsMoveOnlyToAnotherInterface(t *testing.T) {
	moved := 0
	C.SetMoveConns(func() { moved++ })
	defer C.SetMoveConns(nil)
	lastInterface.name = ""
	for i, step := range []struct {
		name string
		want int
	}{{"wlan", 0}, {"wlan", 0}, {"eth", 1}, {"eth", 1}, {"wlan", 2}} {
		if moveConnsTo(step.name); moved != step.want {
			t.Fatalf("step %d, %s: moved %d times, want %d", i, step.name, moved, step.want)
		}
	}
}
