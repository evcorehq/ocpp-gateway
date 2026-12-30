//go:build !functional && !integration

package relay

import (
	"testing"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/trace"
)

func testConnection() *connection {
	return newConnection("default", "CP001", "id", "gateway-1", "boot")
}

// The limits of ADR 0030 section 2: 16 frames, 2 MiB and 30 seconds.
func TestConnection_over(t *testing.T) {
	t.Parallel()

	const (
		halfOfTheBytes = 1 << 20
		allButOne      = holdFrames - one
		almostTooLong  = holdAge - time.Second
	)

	for _, test := range []overCase{
		{"nothing waits", none, none, holdAge, false},
		{"15 frames", allButOne, one, none, false},
		{"16 frames", holdFrames, one, none, true},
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
	for range test.frames {
		conn.frame(make([]byte, test.size))
	}

	now := time.Now().Add(test.waited)
	if got := conn.over(defaultLimits(), now); got != test.want {
		t.Errorf("over = %t, want %t", got, test.want)
	}

	conn.handled(uint64(holdFrames))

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
