//go:build !unit && !integration

package relay_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/relay"
)

const (
	// silentStations is more than a program closes one after the other.
	silentStations = 40
	// bigFrame and bigFrames together are more than the network buffers hold.
	bigFrame  = 1 << 20
	bigFrames = 20
	// quick is the time in which a call ends that must not wait for a silent
	// station. The close handshake with one takes 5 seconds.
	quick = 2 * time.Second
	// closeRaces is how often a station closes while the core sends.
	closeRaces = 50
)

// shortLimits gives a relay short limits, so a test ends in a second.
func shortLimits(target *relay.Relay) {
	relay.Shorten(target, shortAge, shortBeat, manyFrames)
}

// A station that does not read is closed, also when a frame for it blocks the
// Close of the core.
func TestStationThatDoesNotReadIsClosed(t *testing.T) {
	t.Parallel()

	link := newHarness(t, shortLimits)
	_, connect := link.open(t)

	for range bigFrames {
		link.toGateway(t, send(connect, strings.Repeat("x", bigFrame)))
	}

	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusInternalError))
}

// Closed carries the close code of the station, also when a Send of the core
// fails because the station has just closed (RFC 6455 section 7.1.5).
func TestClosedCarriesTheCodeOfTheStation(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	for range closeRaces {
		conn, connect := link.open(t)
		closed := make(chan error, signalBuffer)

		go func() {
			closed <- conn.Close(websocket.StatusNormalClosure, byeReason)
		}()

		for range threeFrames {
			link.toGateway(t, send(connect, coreFrame))
		}

		wantClosed(t, link.fromGateway(t), connect,
			uint32(websocket.StatusNormalClosure))

		// The gateway may close the socket before the station reads the answer.
		err := <-closed
		if err != nil {
			t.Log(err)
		}
	}
}

// openSilent connects stations that answer nothing, not even a close frame.
func (link *harness) openSilent(t *testing.T) {
	t.Helper()

	for range silentStations {
		_, _ = link.open(t)
	}
}

// Drain returns with its context, also with many silent stations.
func TestDrainDoesNotWaitForSilentStations(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	link.openSilent(t)

	ctx, cancel := context.WithTimeout(t.Context(), coreAway)
	defer cancel()

	began := time.Now()

	err := link.relay.Drain(ctx)
	if took := time.Since(began); err == nil || took > quick {
		t.Errorf("Drain returned %v after %v", err, took)
	}
}

// The node goes on with its heartbeat while it closes its sockets.
func TestBeatsGoOnWhileSocketsClose(t *testing.T) {
	t.Parallel()

	link := newHarness(t, shortLimits)
	link.openSilent(t)

	link.end.down.Store(true)
	time.Sleep(shortBeat + shortBeat)
	link.end.down.Store(false)

	back := time.Now()

	for {
		delivery, input := link.next(t)

		err := delivery.Ack(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		if input.GetNodeHeartbeat() != nil && delivery.ID() != "" {
			break
		}
	}

	if took := time.Since(back); took > quick {
		t.Errorf("the first heartbeat came after %v", took)
	}
}

// The core learns that the socket never opened, with the true reason.
func TestConnectWithoutAnswerGivesClosed(t *testing.T) {
	t.Parallel()

	for reason, end := range map[string]func(*harness){
		"connect timed out": func(*harness) {},
		"gateway shutting down": func(link *harness) {
			go func() { _ = link.relay.Drain(context.Background()) }()
		},
	} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()

			link := newHarness(t, nil)
			dialed := link.dial(stationPath, nil, ocpp16)
			connect := link.fromGateway(t)

			end(link)
			wantReason(t, link.fromGateway(t), connect, reason)
			<-dialed
		})
	}
}

// An error of Publish does not prove that the queue did not store Connect.
func TestConnectWithALostReplyGivesClosed(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	link.end.lostReply.Store(true)

	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	wantReason(t, link.fromGateway(t), connect, "connect not published")

	if result := <-dialed; result.err == nil {
		t.Error("the station is connected")
	}
}

// wantReason checks that msg is the Closed of connect with reason.
func wantReason(
	t *testing.T, msg, connect *gateway.GatewayMessage, reason string,
) {
	t.Helper()
	wantClosed(t, msg, connect, codeAbnormalClosure)

	if got := msg.GetClosed().GetReason(); got != reason {
		t.Errorf("reason %q, want %q", got, reason)
	}
}
