package common

import (
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/geodata"
)

const geoLoadRetry = 5 * time.Second

type geoLoadFailure struct {
	err    error
	at     time.Time
	clears uint32
}

// geoLoad is how a rule gets its matcher. A failed load reads the geodata file
// and runs a garbage collection: with the list missing from the file, every
// connection would pay for both, so a rule that failed waits before it tries
// again, unless the files were updated.
type geoLoad[T any] struct {
	failed atomic.TypedValue[*geoLoadFailure]
}

func (l *geoLoad[T]) get(load func(string) (T, error), name string) (matcher T, err error) {
	clears := geodata.CacheClears()
	failed := l.failed.Load()
	if failed != nil && failed.clears == clears && time.Since(failed.at) < geoLoadRetry {
		return matcher, failed.err
	}
	matcher, err = load(name)
	if err != nil {
		l.failed.Store(&geoLoadFailure{err: err, at: time.Now(), clears: clears})
	} else if l.failed.Load() != nil {
		l.failed.Store(nil)
	}
	return matcher, err
}
