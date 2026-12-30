package xhttp

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/aside"
)

func newSpareClient(t *testing.T, reuse *ReuseConfig) *Client {
	t.Helper()
	step, grace := aside.Step, aside.Grace
	aside.Step, aside.Grace = 20*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { aside.Step, aside.Grace = step, grace })
	var created atomic.Int64
	client, err := NewClient(&Config{Mode: "stream-one", ReuseConfig: reuse}, makeTestTransportFactory(&created), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func session(t *testing.T, client *Client, ctx context.Context) *ReuseTransport {
	t.Helper()
	transport, _, err := client.getTransport(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return transport.(*ReuseTransport)
}

func waitClosed(t *testing.T, entry *reuseEntry) {
	t.Helper()
	for deadline := time.Now().Add(4 * time.Second); !entry.isClosed(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the connection stayed open")
		}
	}
}

func TestSpareTakesThePlaceAndTheOldSessionGoesOn(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	if client.SpareConn() != nil {
		t.Fatal("a spare connection for a client without sessions")
	}
	session(t, client, ctx).Close()
	if client.SpareConn() != nil {
		t.Fatal("a spare connection beside an idle one")
	}
	first := session(t, client, ctx)
	spare := client.SpareConn()
	if spare == nil {
		t.Fatal("no spare connection beside one in use")
	}
	kept, over := session(t, client, spare.Kept(ctx)), session(t, client, spare.Spare(ctx))
	if transportID(kept) != transportID(first) || transportID(over) == transportID(first) {
		t.Fatal("the sessions compared went over the wrong connections")
	}
	kept.Close()
	over.Close()
	if over.entry.isClosed() {
		t.Fatal("the spare connection closed after its first session")
	}
	if !spare.Take() {
		t.Fatal("the spare connection was not taken")
	}
	next := session(t, client, ctx)
	defer next.Close()
	if transportID(next) != transportID(over) {
		t.Fatal("the next session did not go over the taken connection")
	}
	time.Sleep(5 * aside.Step)
	if first.entry.isClosed() {
		t.Fatal("the old connection was closed under its session")
	}
	first.Close()
	time.Sleep(aside.Grace / 2)
	if first.entry.isClosed() {
		t.Fatal("the old connection did not wait for what its last session has yet to send")
	}
	waitClosed(t, first.entry)
	if next.entry.isClosed() {
		t.Fatal("the taken connection was closed too")
	}
}

func TestSpareReplacesOneOfAPool(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "3"}), context.Background()
	var used []*ReuseTransport
	for i := 0; i < 3; i++ {
		used = append(used, session(t, client, ctx))
		defer used[len(used)-1].Close()
	}
	spare := client.SpareConn()
	if spare == nil || !spare.Take() {
		t.Fatal("not taken")
	}
	entries := client.uploadManager.entries
	if len(entries) != 3 || entries[0] != used[1].entry || entries[1] != used[2].entry || entries[2] != spare.(*spareConn).spare {
		t.Fatal("the pool did not get the new connection in the place of the one compared")
	}
}

func TestSpareIsNotTakenAfterTheClientCloses(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	defer session(t, client, ctx).Close()
	spare := client.SpareConn()
	_ = client.Close()
	if spare.Take() {
		t.Fatal("taken by a closed client")
	}
	if !spare.(*spareConn).spare.isClosed() {
		t.Fatal("the spare connection outlived its client")
	}
}

func TestReplacedConnectionsDoNotHoldRetireBack(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	for i := 0; i < aside.Limit; i++ {
		defer session(t, client, ctx).Close()
		if spare := client.SpareConn(); spare == nil || !spare.Take() {
			t.Fatal("not taken")
		}
	}
	defer session(t, client, ctx).Close()
	if client.SpareConn() != nil {
		t.Fatal("a spare connection past the limit")
	}
	if !client.Retire() {
		t.Fatal("the replaced connections keep the node on a stuck one")
	}
}

func TestSpareSkipsAConnectionThatTakesNoMore(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1", HMaxRequestTimes: "1"}), context.Background()
	defer session(t, client, ctx).Close()
	if client.SpareConn() != nil {
		t.Fatal("compared a connection new sessions do not use")
	}
}

func TestPinnedToAClosedConnectionOpensNone(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	first := session(t, client, ctx)
	spare := client.SpareConn()
	if !client.Retire() {
		t.Fatal("not retired")
	}
	first.Close()
	waitClosed(t, first.entry)
	if _, _, err := client.getTransport(spare.Kept(ctx)); err == nil {
		t.Fatal("a session over a closed connection")
	}
	if spare.Take() {
		t.Fatal("took the place of a connection that is gone")
	}
}

func TestSpareDoesNotReplaceAClosedConnection(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	defer session(t, client, ctx).Close()
	spare := client.SpareConn()
	spare.(*spareConn).kept.close()
	if spare.Take() {
		t.Fatal("took the place of a connection that is gone")
	}
}

func TestClosedSpareIsNotTaken(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	defer session(t, client, ctx).Close()
	spare := client.SpareConn()
	spare.(*spareConn).spare.close()
	if spare.Take() {
		t.Fatal("a closed connection got into the pool")
	}
}

func TestNoSpareWithoutAPool(t *testing.T) {
	client := newSpareClient(t, nil)
	if transport, _, err := client.getTransport(context.Background()); err != nil || transport == nil {
		t.Fatal(err)
	}
	if client.SpareConn() != nil {
		t.Fatal("a spare connection for a client that opens one per session")
	}
	var created atomic.Int64
	pool := &ReuseConfig{MaxConnections: "1"}
	split, err := NewClient(&Config{Mode: "stream-up", ReuseConfig: pool, DownloadConfig: &Config{ReuseConfig: pool}},
		makeTestTransportFactory(&created), makeTestTransportFactory(&created), true)
	if err != nil {
		t.Fatal(err)
	}
	defer split.Close()
	if _, _, err = split.getTransport(context.Background()); err != nil {
		t.Fatal(err)
	}
	if split.SpareConn() != nil {
		t.Fatal("a spare connection for a client with a pool of its own for downloads")
	}
}

func TestMovesAreNeverRefusedNorHoldRetireBack(t *testing.T) {
	client, ctx := newSpareClient(t, &ReuseConfig{MaxConnections: "1"}), context.Background()
	client.Move()
	seen := map[int64]bool{}
	var sessions []*ReuseTransport
	for i := 0; i < 4; i++ {
		s := session(t, client, ctx)
		seen[transportID(s)] = true
		sessions = append(sessions, s)
		client.Move()
	}
	if len(seen) != 4 {
		t.Fatalf("%d connections, want a new one after every move", len(seen))
	}
	defer session(t, client, ctx).Close()
	if !client.Retire() {
		t.Fatal("the connections moved from keep the node on a stuck one")
	}
	for _, s := range sessions {
		if s.entry.isClosed() {
			t.Fatal("a connection was closed under its session")
		}
		s.Close()
		waitClosed(t, s.entry)
	}
}
