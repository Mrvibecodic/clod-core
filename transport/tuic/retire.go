package tuic

import (
	"time"

	"github.com/metacubex/mihomo/component/aside"

	list "github.com/bahlo/generic-list-go"
)

// retireGrace is how long a connection set aside is left alone after it was
// last taken for a stream: one taken a moment ago may still be opening its
// stream and shows none yet.
const retireGrace = 15 * time.Second

// Retire has the next streams and packet sessions open over new connections
// and reports whether there were connections to set aside. Those are left
// alone: what runs over them goes on for as long as it likes, and each
// connection closes when it carries nothing more. A connection that stalled
// is not asked again, one that only lagged loses nothing. See aside.Set.Full
// for when none is set aside; connections without a stream do not count, here
// or below. The stream connections come first: the packet connections are set
// aside with them only while that keeps to aside.Limit, first time or not, and
// stay where they are otherwise, so a packet session that runs for minutes on
// a connection set aside does not keep the next stream connections in place. A
// pool with packet connections alone has them set aside if they fit.
func (t *PoolClient) Retire() bool {
	t.tcpClientsMutex.Lock()
	defer t.tcpClientsMutex.Unlock()
	t.udpClientsMutex.Lock()
	defer t.udpClientsMutex.Unlock()
	tcp, udp := pooled(&t.tcpClients), pooled(&t.udpClients)
	busy := 0
	for _, client := range tcp {
		if client.OpenStreams() > 0 {
			busy++
		}
	}
	if t.aside.Full(busy) {
		return false
	}
	var old []Client
	if len(tcp) > 0 {
		t.tcpClients.Init()
		old = append(old, tcp...)
	}
	if len(udp) > 0 && t.aside.Len(true)+busy+len(udp) <= aside.Limit {
		t.udpClients.Init()
		old = append(old, udp...)
	}
	if len(old) == 0 {
		return false
	}
	t.aside.Add(true, closeWhenIdle, old...)
	return true
}

// Move has the next streams and packet sessions open over new connections, the
// device having left the way the ones of now go. Those work and what runs over
// them goes on.
func (t *PoolClient) Move() {
	t.tcpClientsMutex.Lock()
	defer t.tcpClientsMutex.Unlock()
	t.udpClientsMutex.Lock()
	defer t.udpClientsMutex.Unlock()
	old := append(pooled(&t.tcpClients), pooled(&t.udpClients)...)
	t.tcpClients.Init()
	t.udpClients.Init()
	t.aside.Add(false, closeWhenIdle, old...)
}

func pooled(clients *list.List[Client]) (found []Client) {
	for it := clients.Front(); it != nil; it = it.Next() {
		if it.Value != nil {
			found = append(found, it.Value)
		}
	}
	return found
}

func closeWhenIdle(client Client, step, _ time.Duration) {
	// The first look comes a step later: a stream that has just taken the
	// connection is yet to be seen on it.
	for time.Sleep(step); client.OpenStreams() > 0 || time.Since(client.LastVisited()) <= retireGrace; {
		time.Sleep(step)
	}
	// Closing waits for a handshake in progress.
	go client.Close()
}
