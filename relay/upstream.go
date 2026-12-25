package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/traceparent"
	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/trace"
)

// The limits of ADR 0030 sections 2 and 5. They are fixed values, not
// settings (ADR 0022).
const (
	// holdAge: at that age the station's own CALL has timed out (EVerest:
	// 30 seconds), and the station is better off offline.
	holdAge = 30 * time.Second
	// holdFrames: a station has one CALL in flight (OCPP-J 1.6 section
	// 4.1.1), so a conforming station stays far below it.
	holdFrames = 16
	// holdBytes: two frames of the 1 MiB ocppj-ws read limit.
	holdBytes = 2 << 20
	// beatEvery: one small write per node every 10 seconds. beatLimit:
	// the node closes its sockets after 20 seconds without a beat, before
	// the core closes their links at 30, so no frame of a closed link can
	// follow (ADR 0030 section 5).
	beatEvery = 10 * time.Second
	beatLimit = 20 * time.Second
	// retryDelay is the pause before the relay tries a failed Publish,
	// Receive or Beat again.
	retryDelay = time.Second
	// watchEvery is how often the relay looks at the backlog of a station
	// that has frames no core has taken yet.
	watchEvery = time.Second
)

// limits are the bounds and intervals of the relay. Tests shorten them.
type limits struct {
	age        time.Duration
	beatEvery  time.Duration
	beatLimit  time.Duration
	retry      time.Duration
	watchEvery time.Duration
	bytes      int64
	frames     int
}

// defaultLimits returns the limits of ADR 0030.
func defaultLimits() limits {
	return limits{
		age:        holdAge,
		beatEvery:  beatEvery,
		beatLimit:  beatLimit,
		retry:      retryDelay,
		watchEvery: watchEvery,
		bytes:      holdBytes,
		frames:     holdFrames,
	}
}

// pending is one message of a connection that waits for the queue. Its span
// ends when it is on the queue.
type pending struct {
	at    time.Time
	span  trace.Span
	msg   queue.Message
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
		at: time.Now(), span: span, msg: encode(conn, msg), final: final,
	})
}

// publish puts the messages of conn on the queue, in order, until it has
// published Closed. While the queue fails it tries again; the messages wait
// in memory (ADR 0030 section 2). Once the socket is closed and its oldest
// message is older than limits.age, it gives up: the core has closed the
// node's sessions by then.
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
	publishCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	err := r.queue.Publish(publishCtx, next.msg)

	cancel()

	if err == nil {
		next.span.End()

		return !conn.published()
	}

	r.report(ctx, fmt.Errorf(
		"relay: publish for station %q connection %s: %w",
		conn.station, conn.id, err,
	))

	if conn.ending() && time.Since(next.at) >= r.limits.age {
		conn.abandon()

		return false
	}

	time.Sleep(r.limits.retry)

	return true
}

// watch checks the limits of conn every limits.watchEvery until done
// closes. It asks the queue for the station's backlog only while frames of
// the station wait, so an idle station costs nothing.
func (r *Relay) watch(
	ctx context.Context,
	conn *connection,
	done <-chan struct{},
) {
	ticker := time.NewTicker(r.limits.watchEvery)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}

		r.refresh(ctx, conn)
		r.check(conn)
	}
}

// refresh asks the queue for the backlog of conn's station while a
// message of the station may wait for the core. A failure keeps the last
// backlog: the held messages show that the queue is down.
func (r *Relay) refresh(ctx context.Context, conn *connection) {
	if !conn.waiting() {
		return
	}

	backlog, err := r.queue.Backlog(ctx, conn.station)
	if err == nil {
		conn.setBacklog(backlog)
	}
}

// check closes conn with 1011 "core unavailable" when a limit of ADR 0030
// section 2 is reached.
func (r *Relay) check(conn *connection) {
	if conn.over(r.limits, time.Now()) {
		conn.close(codeInternalError, reasonCoreAway)
	}
}
