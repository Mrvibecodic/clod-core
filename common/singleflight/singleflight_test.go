package singleflight

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStoreResult(t *testing.T) {
	g := Group[int]{StoreResult: true}
	fail := errors.New("fail")

	started, finish := make(chan struct{}), make(chan struct{})
	first := g.DoChan("k", func() (int, error) {
		close(started)
		<-finish
		return 0, fail
	})
	<-started
	second := g.DoChan("k", func() (int, error) { return 1, nil })
	close(finish)
	for _, ch := range []<-chan Result[int]{first, second} {
		result := <-ch
		assert.Equal(t, fail, result.Err)
		assert.True(t, result.Shared)
	}

	v, err, _ := g.Do("k", func() (int, error) { return 2, nil })
	assert.NoError(t, err, "a shared failure must not be stored")
	assert.Equal(t, 2, v)

	v, err, _ = g.Do("k", func() (int, error) { return 3, fail })
	assert.NoError(t, err)
	assert.Equal(t, 2, v, "a result is stored")
}

func TestStoredResultTakenByLaterCalls(t *testing.T) {
	g := Group[int]{StoreResult: true}
	later := make(chan struct{})
	v, err, _ := g.Do("k", func() (int, error) {
		go func() {
			defer close(later)
			for i := 0; i < 2; i++ {
				v, err, shared := g.Do("k", func() (int, error) { return 2, nil })
				assert.NoError(t, err)
				assert.Equal(t, 1, v)
				assert.True(t, shared)
			}
		}()
		return 1, nil
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, v)
	<-later
}
