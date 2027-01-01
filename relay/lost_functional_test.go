//go:build !unit && !integration

package relay_test

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppgateway/relay"
)

// outage is longer than the age limit of the tests.
const outage = 3 * shortAge

// withShortAge shortens only the age limit.
func withShortAge(target *relay.Relay) {
	relay.Shorten(target, shortAge, longAge, manyFrames)
}

// The core never closes the session of a socket that is gone while the queue is
// away: the node beats again with the same boot id. So its Closed waits for the
// queue, longer than the frames before it.
func TestRecovery_closedOutlivesTheQueue(t *testing.T) {
	t.Parallel()

	link := newHarness(t, withShortAge)
	conn, connect := link.open(t)

	link.end.down.Store(true)
	writeText(t, conn, stationFrame)
	wantCloseStatus(t, conn, websocket.StatusInternalError)
	time.Sleep(outage)
	link.end.down.Store(false)

	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusInternalError))
}

// The core has the Connect, so it can open a session although the gateway
// refuses the upgrade.
func TestRecovery_closedOfRefusedConnectOutlivesTheQueue(t *testing.T) {
	t.Parallel()

	link := newHarness(t, withShortAge)
	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	link.end.down.Store(true)
	<-dialed
	time.Sleep(outage)
	link.end.down.Store(false)

	wantReason(t, link.fromGateway(t), connect, "connect timed out")
}

// A queue that its owner closed takes nothing more, so Drain does not wait for
// the Closed of a station.
func TestRecovery_drainEndsWithAClosedQueue(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, _ := link.open(t)
	conn.CloseRead(t.Context()) // It answers the close of the gateway.

	err := link.end.Close()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), quick)
	defer cancel()

	err = link.relay.Drain(ctx)
	if err != nil {
		t.Errorf("got %v, want nil", err)
	}
}

// A station that tries again during a long outage leaves nothing behind: the
// queue did not take its Connect, so the core needs no Closed.
func TestRecovery_closedOfUnsentConnectEnds(t *testing.T) {
	t.Parallel()

	link := newHarness(t, withShortAge)

	link.end.down.Store(true)
	<-link.dial(stationPath, nil, ocpp16)
	time.Sleep(outage)
	link.end.down.Store(false)

	// The next messages are those of the next try, which the core leaves
	// without an answer. A Closed of the first one would come before its end.
	link.dial(stationPath, nil, ocpp16)

	connect := link.fromGateway(t)
	if connect.GetConnect() == nil {
		t.Fatalf("got %v, want a Connect", connect)
	}

	wantReason(t, link.fromGateway(t), connect, "connect timed out")
}
