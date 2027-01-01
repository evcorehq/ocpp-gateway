package relay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppws"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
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

// closedOnly is the number of messages that wait behind the last frame.
const closedOnly = 1

// outgoing is one Send or Close of the core that waits for the socket. Its
// span ends when the message leaves the outbox.
type outgoing struct {
	msg  *gateway.CoreMessage
	span trace.Span
}

// waitingFrame is a frame of the station that the core is not done with.
type waitingFrame struct {
	at     time.Time
	number uint64
	// size is the length of the frame and frameCost.
	size int64
}

// connection is one station socket, from its upgrade request to its close.
//
// Toward the station it holds the outbox: the Send and Close of the core,
// in order. Toward the core it holds the messages that wait for the queue,
// in order, and knows the frames that the core is not done with.
type connection struct {
	socket       *ocppws.Conn
	result       chan *gateway.ConnectResult
	wake         chan struct{}
	upWake       chan struct{}
	id           string
	operator     string
	station      string
	gatewayID    string
	bootID       string
	lastID       string
	subprotocol  string
	closeReason  string
	outbox       []outgoing
	held         []pending
	waiting      []waitingFrame
	waitingBytes int64
	frames       uint64
	closeCode    int
	mu           sync.Mutex
	full         bool
	final        bool
	// known is true once the queue took the Connect, so that the core can open
	// a session for the connection.
	known bool
}

// newConnection returns a connection of the station of operator with
// connectionID.
func newConnection(
	operator, station, connectionID, gatewayID, bootID string,
) *connection {
	return &connection{
		socket:       nil,
		result:       make(chan *gateway.ConnectResult, signalBuffer),
		wake:         make(chan struct{}, signalBuffer),
		upWake:       make(chan struct{}, signalBuffer),
		id:           connectionID,
		operator:     operator,
		station:      station,
		gatewayID:    gatewayID,
		bootID:       bootID,
		lastID:       "",
		subprotocol:  "",
		closeReason:  "",
		outbox:       nil,
		held:         nil,
		waiting:      nil,
		waitingBytes: none,
		frames:       none,
		closeCode:    noCode,
		mu:           sync.Mutex{},
		full:         false,
		final:        false,
		known:        false,
	}
}

// name returns the name of the station in errors: its operator and its
// identity.
func (c *connection) name() string {
	return c.operator + "/" + c.station
}

// key returns the queue key of the station.
func (c *connection) key() string {
	return gateway.StationKey(c.operator, c.station)
}

// announced records that the queue took the Connect.
func (c *connection) announced() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.known = true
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
		BootId:       c.bootID,
	}
}

// fresh reports whether the message of the core with messageID is new for
// conn, and records it. The queue delivers a message again before any later one
// of the station, so the last id is enough to know a repeat.
func (c *connection) fresh(messageID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if messageID == c.lastID {
		return false
	}

	c.lastID = messageID

	return true
}

// frame returns the next Frame of the station and counts it as waiting, until
// the core says that it is done with it.
func (c *connection) frame(data []byte) *gateway.Frame {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	size := int64(len(data)) + frameCost

	c.frames++
	c.waiting = append(c.waiting, waitingFrame{
		at: now, number: c.frames, size: size,
	})
	c.waitingBytes += size

	// The receive time is the time of the frame for the core, also when it
	// waited in the queue (ocppapi Frame.received_at).
	return &gateway.Frame{
		Data: data, ReceivedAt: timestamppb.New(now), Number: c.frames,
	}
}

// handled records that the core is done with frame number and every earlier
// one.
func (c *connection) handled(number uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for len(c.waiting) > none && c.waiting[first].number <= number {
		c.waitingBytes -= c.waiting[first].size
		c.waiting = c.waiting[afterFirst:]
	}
}

// enqueue adds one message for the queue, after the earlier ones.
func (c *connection) enqueue(msg pending) {
	c.mu.Lock()
	c.held = append(c.held, msg)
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

	// The array behind held lives on. It must not keep the message.
	var released pending

	c.held[first] = released
	c.held = c.held[afterFirst:]

	return done.final
}

// abandon drops the messages that wait for the queue, and ends their spans. It
// keeps Closed when the core can have a session for the connection: nothing
// else ends that session. It reports whether Closed is left.
func (c *connection) abandon() bool {
	c.mu.Lock()
	known := c.known
	c.mu.Unlock()

	if known {
		c.drop(closedOnly)
	} else {
		c.drop(none)
	}

	return known
}

// drop drops the messages that wait for the queue, but not the last ones, whose
// number is kept. It ends the spans of those that it drops.
func (c *connection) drop(kept int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	lost := c.held[:len(c.held)-kept]
	for index := range lost {
		fail(lost[index].span, "queue unavailable")
		lost[index].span.End()
	}

	// A new array, so that the old one does not keep the frames.
	c.held = slices.Clone(c.held[len(lost):])
}

// ending reports whether Closed waits for the queue: the socket is gone.
func (c *connection) ending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.final
}

// over reports whether the frames that the core is not done with reach a
// limit of ADR 0030 section 2 at now: their size or the age of the oldest.
func (c *connection) over(bounds limits, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.waiting) == none {
		return false
	}

	return c.waitingBytes >= bounds.bytes ||
		now.Sub(c.waiting[first].at) >= bounds.age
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
func (c *connection) attach(socket *ocppws.Conn) {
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

	if errors.Is(err, ocppws.ErrBinaryMessage) {
		return codeUnsupportedData, ""
	}

	if closed, ok := errors.AsType[*ocppws.CloseError](err); ok {
		return closed.Code, closed.Reason
	}

	return codeAbnormalClosure, ""
}

// send writes data to the socket within limit. A write blocks while the station
// does not read, and the Close of the core waits behind it.
//
// When the station did not take data in time, Closed reports 1011. After any
// other error the socket is already closing, and Closed reports what the
// station sent.
func (c *connection) send(
	ctx context.Context,
	data []byte,
	limit time.Duration,
) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	err := c.socket.Write(ctx, data)
	if err == nil {
		return nil
	}

	if ctx.Err() != nil {
		c.setCloseStatus(codeInternalError, reasonNotReading)
	}

	_ = c.socket.Close(codeInternalError, "")

	return fmt.Errorf("relay: write: %w", err)
}

// discard ends the spans of messages that no longer reach the socket.
func discard(msgs []outgoing) {
	for _, next := range msgs {
		fail(next.span, "socket closed")
		next.span.End()
	}
}
