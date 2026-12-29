package adapter

import (
	"testing"
	"time"
)

// nextPathCheck polls once a second until a comparison is due and returns when.
func nextPathCheck(t *testing.T, c *PathCheck, delay uint16, now time.Time) time.Time {
	t.Helper()
	for end := now.Add(2 * pathCheckMax); !c.Due("a", delay, now); now = now.Add(time.Second) {
		if now.After(end) {
			t.Fatal("no comparison")
		}
	}
	return now
}

func TestPathCheckComparesLessAndLess(t *testing.T) {
	var c PathCheck
	now := time.Unix(1_000_000, 0)
	for i, want := range []time.Duration{pathCheckFirst, pathCheckWait, 2 * pathCheckWait, pathCheckMax, pathCheckMax} {
		at := nextPathCheck(t, &c, 50, now)
		if waited := at.Sub(now); waited < want*3/4 || waited > want*5/4+time.Second {
			t.Fatalf("comparison %d after %s, want about %s", i, waited, want)
		}
		if c.Due("a", 50, at.Add(2*pathCheckMax)) {
			t.Fatal("due again while one is running")
		}
		c.End("a", true, 50, at)
		now = at
	}
}

func TestPathCheckComesSoonerWhenTheWayGetsWorse(t *testing.T) {
	var c PathCheck
	now := time.Unix(1_000_000, 0)
	for i := 0; i < 5; i++ {
		now = nextPathCheck(t, &c, 50, now)
		c.End("a", true, 50, now)
	}
	if c.Due("a", 200, now.Add(pathCheckWait/2)) {
		t.Fatal("compared too soon after the last time")
	}
	now = now.Add(pathCheckWait * 5 / 4)
	if c.Due("a", 80, now) || c.Due("b", 200, now) {
		t.Fatal("a little slower, or another address, is no worse way")
	}
	if !c.Due("a", 200, now) {
		t.Fatal("the way got worse and nothing is compared")
	}
	c.End("a", true, 200, now)
	if c.Due("a", 200, now.Add(pathCheckWait*5/4)) {
		t.Fatal("the way is as slow for a new connection, and it is compared again")
	}
}

func TestPathCheckIsRareForALoadedNode(t *testing.T) {
	var c PathCheck
	now := time.Unix(1_000_000, 0)
	compared := 0
	for i := 0; i < 24*60; i++ {
		if now = now.Add(time.Minute); c.Due("a", 400, now) {
			c.End("a", true, 60, now)
			compared++
		}
	}
	if compared > 24*5 {
		t.Fatalf("%d comparisons a day", compared)
	}
}

func TestPathCheckWithNothingToCompareStaysDue(t *testing.T) {
	var c PathCheck
	now := nextPathCheck(t, &c, 50, time.Unix(1_000_000, 0))
	c.End("a", false, 0, now)
	if !c.Due("a", 50, now) {
		t.Fatal("a node without streams used its turn up")
	}
}
