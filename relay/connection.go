package relay

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
	"go.opentelemetry.io/otel/trace"
)

// outboxLimit is how many messages of the core may wait for one socket.
// The core sends at most one CALL at a time per station (OCPP-J 1.6
// section 4.1.1), so a longer queue means the socket does not keep up. The
// relay then closes it with 1011.
const outboxLimit = 1024

// signalBuffer lets one wake-up or one ConnectResult wait without a reader.
const signalBuffer = 1

// noCode means the relay has not chosen a close code yet.
const noCode = 0

// none is an empty count, and first the index of the oldest message.
const (
	none       = 0
	first      = 0
	afterFirst = 1
)

// outgoing is one Send or Close of the core that waits for the socket. Its
// span ends when the message leaves the outbox.
type outgoing struct {
	msg  *gateway.CoreMessage
	span trace.Span
}

// connection is one station socket, from its upgrade request to its close.
//
// Toward the station it holds the outbox: the Send and Close of the core,
// in order. Toward the core it holds the messages that wait for the queue,
// in order, and the last backlog the queue reported for the station.
type connection struct {
	socket      *ocppjws.Conn
	result      chan *gateway.ConnectResult
	wake        chan struct{}
	upWake      chan struct{}
	backlogAt   time.Time
	id          string
	operator    string
	station     string
	gatewayID   string
	subprotocol string
	closeReason string
	outbox      []outgoing
	held        []pending
	backlog     queue.Backlog
	heldBytes   int64
	lastSeq     int64
	closeCode   int
	mu          sync.Mutex
	full        bool
	final       bool
	dirty       bool
}

// newConnection returns a connection of the station of operator with
// connectionID.
func newConnection(
	operator, station, connectionID, gatewayID string,
) *connection {
	return &connection{
		socket:      nil,
		result:      make(chan *gateway.ConnectResult, signalBuffer),
		wake:        make(chan struct{}, signalBuffer),
		upWake:      make(chan struct{}, signalBuffer),
		backlogAt:   time.Time{},
		id:          connectionID,
		operator:    operator,
		station:     station,
		gatewayID:   gatewayID,
		subprotocol: "",
		closeReason: "",
		outbox:      nil,
		held:        nil,
		backlog:     queue.Backlog{Messages: none, Bytes: none, Oldest: none},
		heldBytes:   none,
		lastSeq:     none,
		closeCode:   noCode,
		mu:          sync.Mutex{},
		full:        false,
		final:       false,
		dirty:       false,
	}
}

// name returns the name of the station on the queue.
func (c *connection) name() string {
	return queue.StationID(c.operator, c.station)
}

// agree records the subprotocol the core agreed to for conn.
func (c *connection) agree(subprotocol string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.subprotocol = subprotocol
}

// agreed returns the subprotocol the core agreed to for conn.
func (c *connection) agreed() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.subprotocol
}

// envelope returns a GatewayMessage of conn with no body yet. Every one
// carries the operator, the station, the connection, the gateway node and the
// agreed subprotocol, so a core without a record of the station rebuilds the
// link from any message (ADR 0030 section 4).
func (c *connection) envelope() *gateway.GatewayMessage {
	c.mu.Lock()
	defer c.mu.Unlock()

	return &gateway.GatewayMessage{
		StationId:    c.station,
		ConnectionId: c.id,
		Body:         nil,
		GatewayId:    c.gatewayID,
		Subprotocol:  c.subprotocol,
		Traceparent:  "",
		OperatorSlug: c.operator,
	}
}

// fresh reports whether a message of the core with sequence seq is new for
// conn, and records it. The queue gives each message of a station a
// growing sequence, and the same one when it delivers it again (ADR 0030
// section 7).
func (c *connection) fresh(seq int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if seq <= c.lastSeq {
		return false
	}

	c.lastSeq = seq

	return true
}

// enqueue adds one message for the queue, after the earlier ones.
func (c *connection) enqueue(msg pending) {
	c.mu.Lock()
	c.held = append(c.held, msg)
	c.heldBytes += int64(len(msg.msg.Body))
	c.final = c.final || msg.final
	c.mu.Unlock()

	signal(c.upWake)
}

// next waits for the oldest message for the queue and returns it. It
// stays held until published removes it.
func (c *connection) next() pending {
	for {
		c.mu.Lock()

		if len(c.held) > none {
			msg := c.held[first]
			c.mu.Unlock()

			return msg
		}

		c.mu.Unlock()
		<-c.upWake
	}
}

// published removes the oldest message for the queue, which is now on it.
// It reports whether that was Closed, the last one.
func (c *connection) published() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	done := c.held[first]
	c.held = c.held[afterFirst:]
	c.heldBytes -= int64(len(done.msg.Body))
	c.dirty = true

	return done.final
}

// abandon ends the spans of the messages that never reach the queue.
func (c *connection) abandon() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, lost := range c.held {
		fail(lost.span, "queue unavailable")
		lost.span.End()
	}
}

// ending reports whether Closed waits for the queue: the socket is gone.
func (c *connection) ending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.final
}

// waiting reports whether a message of conn may still wait for the core:
// one is held, one was published since the last backlog, or the last
// backlog was not empty.
func (c *connection) waiting() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.held) > none || c.dirty || c.backlog.Messages > none
}

// setBacklog records the backlog the queue reported now.
func (c *connection) setBacklog(backlog queue.Backlog) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.backlog = backlog
	c.backlogAt = time.Now()
	c.dirty = false
}

// over reports whether the messages that no core has taken yet reach a
// limit of ADR 0030 section 2 at now: their count, their size or the age
// of the oldest. They are the held ones and the backlog of the queue.
func (c *connection) over(bounds limits, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	var oldest time.Duration

	if len(c.held) > none {
		oldest = now.Sub(c.held[first].at)
	}

	if c.backlog.Messages > none {
		oldest = max(oldest, c.backlog.Oldest+now.Sub(c.backlogAt))
	}

	return len(c.held)+c.backlog.Messages >= bounds.frames ||
		c.heldBytes+c.backlog.Bytes >= bounds.bytes ||
		oldest >= bounds.age
}

// answer hands the ConnectResult of the core to the waiting upgrade. A
// second answer, for example a message delivered twice, is dropped.
func (c *connection) answer(result *gateway.ConnectResult) {
	select {
	case c.result <- result:
	default:
	}
}

// push queues a Send or Close of the core for the socket. When the outbox
// is full, the socket closes with 1011 and further messages are dropped.
func (c *connection) push(next outgoing) {
	c.mu.Lock()

	switch {
	case c.full:
		discard([]outgoing{next})
	case len(c.outbox) >= outboxLimit:
		c.full = true
		next.msg = &gateway.CoreMessage{
			StationId:    c.station,
			ConnectionId: c.id,
			Body: &gateway.CoreMessage_Close{
				Close: &gateway.Close{
					Code:   codeInternalError,
					Reason: reasonTooManyFrames,
				},
			},
			GatewayId:    c.gatewayID,
			Traceparent:  "",
			OperatorSlug: c.operator,
		}
		fail(next.span, reasonTooManyFrames)
		c.outbox = append(c.outbox, next)
	default:
		c.outbox = append(c.outbox, next)
	}

	c.mu.Unlock()

	signal(c.wake)
}

// signal wakes the one goroutine that waits on wake, if any.
func signal(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// take returns the waiting messages and empties the outbox.
func (c *connection) take() []outgoing {
	c.mu.Lock()
	defer c.mu.Unlock()

	msgs := c.outbox
	c.outbox = nil

	return msgs
}

// attach sets the socket once the upgrade is complete. When a close was
// asked for before, for example by a drain, it closes the socket at once.
func (c *connection) attach(socket *ocppjws.Conn) {
	c.mu.Lock()
	c.socket = socket
	code, reason := c.closeCode, c.closeReason
	c.mu.Unlock()

	if code != noCode {
		_ = socket.Close(code, reason)
	}
}

// setCloseStatus records the close code and reason the relay chose. The
// first one wins.
func (c *connection) setCloseStatus(code int, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closeCode == noCode {
		c.closeCode = code
		c.closeReason = reason
	}
}

// close records the code and reason and closes the socket, if it is open
// yet.
func (c *connection) close(code int, reason string) {
	c.setCloseStatus(code, reason)

	c.mu.Lock()
	socket := c.socket
	c.mu.Unlock()

	if socket != nil {
		_ = socket.Close(code, reason)
	}
}

// closeStatus returns the close code and reason that Closed reports: the
// one the relay chose, else the one in err from the socket.
func (c *connection) closeStatus(err error) (int, string) {
	c.mu.Lock()
	code, reason := c.closeCode, c.closeReason
	c.mu.Unlock()

	if code != noCode {
		return code, reason
	}

	if errors.Is(err, ocppjws.ErrBinaryMessage) {
		return codeUnsupportedData, ""
	}

	if closed, ok := errors.AsType[*ocppjws.CloseError](err); ok {
		return closed.Code, closed.Reason
	}

	return codeAbnormalClosure, ""
}

// write sends the messages of the core to the socket in order until done
// closes or a Close of the core closes the socket.
func (c *connection) write(
	ctx context.Context,
	done <-chan struct{},
	telemetry *instruments,
) {
	for {
		select {
		case <-done:
			return
		case <-c.wake:
		}

		if !c.deliver(ctx, c.take(), telemetry) {
			return
		}
	}
}

// deliver applies msgs to the socket in order. It reports false once the
// socket is closing.
func (c *connection) deliver(
	ctx context.Context,
	msgs []outgoing,
	telemetry *instruments,
) bool {
	for index, next := range msgs {
		if !c.apply(ctx, next, telemetry) {
			discard(msgs[index+afterFirst:])

			return false
		}
	}

	return true
}

// apply writes one Send to the socket or closes it. It reports false once the
// socket is closing.
func (c *connection) apply(
	ctx context.Context,
	next outgoing,
	telemetry *instruments,
) bool {
	defer next.span.End()

	if closing := next.msg.GetClose(); closing != nil {
		next.span.SetAttributes(closeCodeKey.Int(int(closing.GetCode())))
		c.close(int(closing.GetCode()), closing.GetReason())

		return false
	}

	data := next.msg.GetSend().GetData()
	next.span.SetAttributes(sizeKey.Int(len(data)))

	err := c.socket.Write(ctx, data)
	if err != nil {
		fail(next.span, "socket write failed")
		c.close(codeInternalError, "")

		return false
	}

	telemetry.frame(
		trace.ContextWithSpan(ctx, next.span), toStation, len(data),
	)

	return true
}

// discard ends the spans of messages that no longer reach the socket.
func discard(msgs []outgoing) {
	for _, next := range msgs {
		fail(next.span, "socket closed")
		next.span.End()
	}
}
