package resource

import (
	"os"

	"github.com/metacubex/mihomo/common/utils"
)

type preloaded[V any] struct {
	hash     utils.HashType
	contents V
	err      error
}

// Preload parses the file on the device ahead of Initial, which then takes the
// result if the file is still the same. Nothing else happens before Initial:
// no update is reported and no refresh is scheduled.
func (f *Fetcher[V]) Preload() {
	f.loadBufMutex.Lock()
	defer f.loadBufMutex.Unlock()
	if f.hash.IsValid() {
		return
	}
	buf, err := os.ReadFile(f.vehicle.Path())
	if err != nil {
		return
	}
	contents, err := f.parser(buf)
	f.preloaded = &preloaded[V]{hash: utils.MakeHash(buf), contents: contents, err: err}
}

func (f *Fetcher[V]) parse(buf []byte, hash utils.HashType) (V, error) {
	p := f.preloaded
	f.preloaded = nil
	if p != nil && p.hash.Equal(hash) {
		return p.contents, p.err
	}
	return f.parser(buf)
}
