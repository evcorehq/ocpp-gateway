//go:build !functional && !integration

package relay

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/trace"
)

const gatewayID = "gateway-1"

func testConnection() *connection {
	return newConnection("default", "CP001", "id", gatewayID, "boot")
}

// The limits of ADR 0030 section 2: 2 MiB and 30 seconds. A 2.1 station can
// send many SEND messages while its CALL waits, so their number has no limit of
// its own.
func TestConnection_over(t *testing.T) {
	t.Parallel()

	const (
		halfOfTheBytes = 1<<20 - frameCost
		streams        = 1000
		streamSize     = 200
		mostFrames     = holdBytes / frameCost
		almostTooLong  = holdAge - time.Second
	)

	for _, test := range []overCase{
		{"nothing waits", none, none, holdAge, false},
		{"1000 SENDs", streams, streamSize, none, false},
		{"4096 empty frames", mostFrames, none, none, true},
		{"1 MiB", one, halfOfTheBytes, none, false},
		{"2 MiB", one + one, halfOfTheBytes, none, true},
		{"29 seconds", one, one, almostTooLong, false},
		{"30 seconds", one, one, holdAge, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			checkOver(t, test)
		})
	}
}

// overCase is a number of waiting frames of one size, and whether they are over
// the limits after a time.
type overCase struct {
	name         string
	frames, size int
	waited       time.Duration
	want         bool
}

func checkOver(t *testing.T, test overCase) {
	t.Helper()

	conn := testConnection()
	last := uint64(none)

	for range test.frames {
		last++

		conn.frame(make([]byte, test.size))
	}

	now := time.Now().Add(test.waited)
	if got := conn.over(defaultLimits(), now); got != test.want {
		t.Errorf("over = %t, want %t", got, test.want)
	}

	conn.handled(last)

	if conn.waitingBytes != none || conn.over(defaultLimits(), now) {
		t.Error("frames that the core handled still count")
	}
}

// When 1024 messages wait for the socket, the next one becomes a Close with
// 1011, and the later ones are dropped.
func TestConnection_pushOverTheLimit(t *testing.T) {
	t.Parallel()

	conn := testConnection()
	//nolint:exhaustruct_v5 // Only the kind of the message matters.
	msg := &gateway.CoreMessage{
		Body: &gateway.CoreMessage_Send{Send: &gateway.Send{}},
	}

	span := trace.SpanFromContext(t.Context())

	for range outboxLimit + one + one {
		conn.push(outgoing{msg: msg, span: span})
	}

	msgs := conn.take()
	if len(msgs) != outboxLimit+one {
		t.Fatalf("%d messages wait, want %d", len(msgs), outboxLimit+one)
	}

	last := msgs[outboxLimit].msg.GetClose()
	if last.GetCode() != codeInternalError ||
		msgs[outboxLimit-one].msg.GetClose() != nil {
		t.Errorf("the last message is %v, want one Close with 1011", last)
	}
}

// A drain does not see a station that connects at the same moment. Its socket
// must close with 1001, or the drain waits for a station that knows nothing.
func TestRelay_addWhileItDrains(t *testing.T) {
	t.Parallel()

	//nolint:exhaustruct_v5 // The defaults are good.
	target := New(nil, gatewayID, Options{})

	early := testConnection()
	target.add(early)

	if early.closeCode != noCode {
		t.Errorf("close code before the drain = %d", early.closeCode)
	}

	err := target.Drain(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	late := testConnection()
	target.add(late)

	if late.closeCode != codeGoingAway {
		t.Errorf("close code = %d, want %d", late.closeCode, codeGoingAway)
	}
}

// Stations connect while the relay drains. Each one that the relay took closes
// with 1001, and the drain ends.
func TestRelay_addAndDrain(t *testing.T) {
	t.Parallel()

	const stations = 50

	ctx, cancel := context.WithTimeout(t.Context(), holdAge)
	defer cancel()

	//nolint:exhaustruct_v5 // The defaults are good.
	target := New(nil, gatewayID, Options{})
	start := make(chan struct{})

	var group sync.WaitGroup

	for number := range stations {
		group.Go(func() {
			<-start

			conn := newConnection(
				"default", "CP001", strconv.Itoa(number), gatewayID, "boot",
			)

			if target.begin() {
				defer target.end()

				target.add(conn)
				waitGoingAway(ctx, t, conn)
			}
		})
	}

	group.Go(func() {
		<-start

		err := target.Drain(ctx)
		if err != nil {
			t.Error(err)
		}
	})

	close(start)
	group.Wait()
}

// waitGoingAway waits until conn closes with 1001.
func waitGoingAway(ctx context.Context, t *testing.T, conn *connection) {
	t.Helper()

	for code := noCode; code != codeGoingAway; code, _ = conn.closeStatus(nil) {
		if ctx.Err() != nil {
			t.Error("the station stays connected")

			return
		}

		time.Sleep(time.Millisecond)
	}
}

// The queue has a published message, so the connection no longer holds its
// frame. Otherwise frames that do not count toward the limits of ADR 0030
// would stay in memory.
func TestConnection_published_releasesTheMessage(t *testing.T) {
	t.Parallel()

	conn := testConnection()
	hold(
		t.Context(), conn, conn.envelope(),
		trace.SpanFromContext(t.Context()), false,
	)

	held := conn.held
	conn.published()

	if held[first].msg != nil {
		t.Error("the connection still holds the published message")
	}
}
