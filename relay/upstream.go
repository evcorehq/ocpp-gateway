package relay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/traceparent"
	"github.com/evcorehq/ocppqueue"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// The limits of ADR 0030 sections 2 and 5. They are fixed values, not
// settings (ADR 0022).
const (
	// holdAge: at that age the station's own CALL has timed out (EVerest:
	// 30 seconds), and the station is better off offline.
	holdAge = 30 * time.Second
	// holdBytes: two frames of the 1 MiB ocppws read limit. There is no limit
	// for the number of frames: a station has one CALL in flight, but it can
	// send any number of SEND messages behind it (OCPP 2.1 Part 4, section
	// 4.1.1).
	holdBytes = 2 << 20
	// frameCost counts for each frame next to its size, because a short frame
	// uses memory too.
	frameCost = 512
	// beatEvery: one small write per node every 10 seconds. beatLimit:
	// the node closes its sockets after 20 seconds without a beat, before
	// the core closes their links at 30, so no frame of a closed link can
	// follow (ADR 0030 section 5).
	beatEvery = 10 * time.Second
	beatLimit = 20 * time.Second
	// beatTimeout bounds one beat, so a queue that hangs cannot move the
	// close of the sockets past the 30 seconds of the core.
	beatTimeout = 5 * time.Second
	// retryDelay is the pause before the relay tries a failed Publish or
	// Receive again.
	retryDelay = time.Second
	// writeLimit is how long a station may take to read one frame. It is
	// the time after which a station's own CALL times out, too.
	writeLimit = 30 * time.Second
	// watchEvery is how often the relay looks at the age of the frames of a
	// station.
	watchEvery = time.Second
)

// errEncode reports a message that cannot go on the queue, for example with
// text of the station that is not UTF-8.
var errEncode = errors.New("encode")

// limits are the bounds and intervals of the relay. Tests shorten them.
type limits struct {
	age        time.Duration
	beatEvery  time.Duration
	beatLimit  time.Duration
	retry      time.Duration
	write      time.Duration
	watchEvery time.Duration
	bytes      int64
}

// defaultLimits returns the limits of ADR 0030.
func defaultLimits() limits {
	return limits{
		age:        holdAge,
		beatEvery:  beatEvery,
		beatLimit:  beatLimit,
		retry:      retryDelay,
		write:      writeLimit,
		watchEvery: watchEvery,
		bytes:      holdBytes,
	}
}

// pending is one message of a connection that waits for the queue. Its span
// ends when it is on the queue.
type pending struct {
	at    time.Time
	span  trace.Span
	msg   *gateway.CoreInput
	final bool
}

// hold queues msg for conn's publisher, with the trace of ctx. final marks
// Closed, the last one.
func hold(
	ctx context.Context,
	conn *connection,
	msg *gateway.GatewayMessage,
	span trace.Span,
	final bool,
) {
	msg.Traceparent = traceparent.FromContext(ctx)

	conn.enqueue(pending{
		at: time.Now(), span: span, msg: stationInput(msg), final: final,
	})
}

// publish puts the messages of conn on the queue, in order, until it has
// published Closed. While the queue fails it tries again; the messages wait
// in memory (ADR 0030 section 2).
//
// Once the socket is closed and its oldest message is older than limits.age,
// it drops the frames. Closed waits on when the core can have a session for
// conn. The core cannot find out by itself: it checks no node while the queue
// is away, and then this node beats again with the same boot id. A Connect that
// the queue did not take leaves nothing, so the stations that try again during
// an outage do not pile up. A queue that the program closed takes nothing more,
// so then it drops Closed too.
func (r *Relay) publish(ctx context.Context, conn *connection) {
	for r.publishNext(ctx, conn) {
	}
}

// publishNext publishes the oldest message of conn, or waits a little
// when the queue fails. It reports false once conn has nothing more to
// publish.
func (r *Relay) publishNext(ctx context.Context, conn *connection) bool {
	next := conn.next()
	ctx = trace.ContextWithSpan(ctx, next.span)

	err := r.publishInput(ctx, conn.key(), next.msg)
	if err == nil {
		next.span.End()

		return !conn.published()
	}

	r.report(ctx, fmt.Errorf(
		"relay: publish for station %q connection %s: %w",
		conn.name(), conn.id, err,
	))

	if conn.ending() && !r.goesOn(conn, next, err) {
		return false
	}

	time.Sleep(r.limits.retry)

	return true
}

// goesOn reports whether a message of conn, whose socket is gone, still waits
// for the queue after err. It drops the messages that do not: the frames at the
// age limit, and every message when the program closed the queue.
func (r *Relay) goesOn(conn *connection, next pending, err error) bool {
	switch {
	case errors.Is(err, ocppqueue.ErrClosed):
		conn.drop(none)

		return false
	case time.Since(next.at) >= r.limits.age:
		return conn.abandon()
	default:
		return true
	}
}

// watch checks the age limit of conn every limits.watchEvery until done
// closes. The other limits need no clock: [Relay.read] checks them.
func (r *Relay) watch(conn *connection, done <-chan struct{}) {
	ticker := time.NewTicker(r.limits.watchEvery)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			r.check(conn)
		}
	}
}

// check closes conn with 1011 "core unavailable" when a limit of ADR 0030
// section 2 is reached.
func (r *Relay) check(conn *connection) {
	if conn.over(r.limits, time.Now()) {
		conn.close(codeInternalError, reasonCoreAway)
	}
}

// publishInput puts input on the queue for the core, in the order of key.
func (r *Relay) publishInput(
	ctx context.Context, key string, input *gateway.CoreInput,
) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()

	body, err := proto.Marshal(input)
	if err != nil {
		return fmt.Errorf("%w: %w", errEncode, err)
	}

	err = r.queue.Publish(ctx, gateway.CoreDestination, ocppqueue.Message{
		Key: key, Body: body,
	})
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}

	return nil
}

// stationInput wraps a message about one station for the core.
func stationInput(msg *gateway.GatewayMessage) *gateway.CoreInput {
	return &gateway.CoreInput{
		Body: &gateway.CoreInput_GatewayMessage{GatewayMessage: msg},
	}
}
