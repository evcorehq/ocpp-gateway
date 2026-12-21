package relay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// DefaultConnectTimeout is how long the relay holds an upgrade for the
// ConnectResult of the core when [Options.ConnectTimeout] is zero.
//
// The core decides on a Connect in milliseconds, and the station's own
// timeouts are around 30 seconds (ADR 0030 section 3).
const DefaultConnectTimeout = 10 * time.Second

// WebSocket close codes the relay sends or reports (RFC 6455 section 7.4.1).
const (
	codeProtocolError    = 1002
	codeUnsupportedData  = 1003
	codeGoingAway        = 1001
	codeAbnormalClosure  = 1006
	codeInternalError    = 1011
	reasonNoSubprotocol  = "no agreed subprotocol"
	reasonConnectTimeout = "connect timed out"
	reasonGatewayStops   = "gateway shutting down"
	reasonCoreAway       = "core unavailable"
	reasonTooManyFrames  = "too many frames for the station"
)

// noTasks is the count of open requests and publishers of an idle relay.
const noTasks = 0

// noTimeout is the zero [Options.ConnectTimeout]: use the default.
const noTimeout time.Duration = 0

// noPings turns off the pings of the gateway. The station pings on its
// WebSocketPingInterval and the gateway answers (OCPP-J 1.6 section 5.3).
const noPings time.Duration = 0

// drainParallel is how many sockets the relay closes at a time. Each close
// waits up to 5 seconds for the close frame of the station, so about 64
// sockets close inside the 10 second drain bound of ADR 0030 section 8,
// even when no station answers. Most stations answer at once.
const drainParallel = 32

// ErrStationMismatch is reported through [Options.OnError] when the core
// sends a message whose station id differs from the station of the
// connection it names. The relay drops the message.
var ErrStationMismatch = errors.New("relay: station id does not match")

// ErrEmptyMessage is reported through [Options.OnError] when the core sends
// a message with no ConnectResult, Send or Close in it. The relay drops it.
var ErrEmptyMessage = errors.New("relay: message from the core is empty")

// Options change how a [Relay] works. The zero value is ready to use.
type Options struct {
	// OnError, when not nil, receives each problem that the relay meets but
	// cannot return to a caller: a failed Receive, Publish or Beat, a
	// message from the core that does not decode. It must not block. The
	// program logs them.
	OnError func(err error)

	// ConnectTimeout is how long the relay holds an upgrade for the
	// ConnectResult of the core. Zero means [DefaultConnectTimeout].
	ConnectTimeout time.Duration

	// ReadLimit is the largest frame a station may send, in bytes. Zero
	// means the ocppj-ws default, 1 MiB.
	ReadLimit int64
}

// Relay moves the frames of the station sockets to and from the queue. It
// is an [http.Handler] for the station listener.
//
// Run [Relay.Run] to beat and to apply the messages of the core, wait for
// [Relay.Ready] before the listener takes stations, and call [Relay.Drain]
// to stop. A Relay is safe for concurrent use.
type Relay struct {
	queue     queue.Gateway
	ws        *ocppjws.Handler
	conns     map[string]*connection
	stopped   chan struct{}
	idle      chan struct{}
	ready     chan struct{}
	options   Options
	gatewayID string
	boot      string
	ids       *uuidSource
	limits    limits
	active    int
	mu        sync.Mutex
	readyOnce sync.Once
	draining  bool
}

// slotKey is the context key of the [slot] of one HTTP request.
type slotKey struct{}

// slot joins the accept step of one upgrade to its serve step. ocppj-ws
// derives the context of the serve step from the request context, so both
// steps see the same slot.
type slot struct {
	conn *connection
}

// New returns a relay for the gateway node gatewayID on its end of the
// queue. The node gets a new boot id, a UUID version 7 (ADR 0030 section
// 5).
func New(
	end queue.Gateway,
	gatewayID string,
	options Options,
) *Relay {
	if options.ConnectTimeout <= noTimeout {
		options.ConnectTimeout = DefaultConnectTimeout
	}

	relay := &Relay{
		queue:     end,
		ws:        nil,
		conns:     make(map[string]*connection),
		stopped:   make(chan struct{}),
		idle:      make(chan struct{}),
		ready:     make(chan struct{}),
		options:   options,
		gatewayID: gatewayID,
		boot:      "",
		ids: &uuidSource{
			last:    noTasks,
			counter: counterStart,
			mu:      sync.Mutex{},
		},
		limits:    defaultLimits(),
		active:    noTasks,
		mu:        sync.Mutex{},
		readyOnce: sync.Once{},
		draining:  false,
	}

	relay.boot = relay.ids.next(time.Now())

	relay.ws = &ocppjws.Handler{
		Accept:       relay.accept,
		Serve:        relay.serve,
		ReadLimit:    options.ReadLimit,
		PingInterval: noPings,
	}

	return relay
}

// ServeHTTP serves one station connection request. While the relay drains
// it answers 503 Service Unavailable.
func (r *Relay) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if !r.begin() {
		http.Error(writer, reasonGatewayStops, http.StatusServiceUnavailable)

		return
	}
	defer r.end()

	held := &slot{conn: nil}
	ctx := context.WithValue(request.Context(), slotKey{}, held)
	r.ws.ServeHTTP(writer, request.WithContext(ctx))

	// The core accepted the station, but the serve step never ran or the
	// upgrade closed at once: the core still needs to learn that the
	// socket is gone.
	if held.conn != nil && r.remove(held.conn) {
		code, reason := held.conn.closeStatus(nil)
		closed(held.conn, code, reason)
	}
}

// Ready is closed once the node's first beat is on the queue. Open the
// station listener only then, so no station connects before the core can
// know the node.
func (r *Relay) Ready() <-chan struct{} {
	return r.ready
}

// Run beats for the node and applies the messages of the core until ctx
// ends: ConnectResult, Send and Close. A failed Receive or Beat is
// reported through [Options.OnError] and tried again, so a queue that
// comes back is used again. Run returns nil when ctx ends.
func (r *Relay) Run(ctx context.Context) error {
	var beats sync.WaitGroup

	beats.Go(func() { r.beat(ctx) })

	for r.receive(ctx) {
	}

	beats.Wait()

	return nil
}

// Drain stops the relay. It refuses every new upgrade, closes each open
// socket with 1001 Going Away, and waits until every connection has ended
// and its Closed is published (ADR 0030 section 8). It returns an error
// when ctx ends first.
func (r *Relay) Drain(ctx context.Context) error {
	closeAll(r.stop(), codeGoingAway, reasonGatewayStops)

	select {
	case <-r.idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("relay: drain: %w", context.Cause(ctx))
	}
}

// receive applies the next message of the core. It reports false when ctx
// has ended.
func (r *Relay) receive(ctx context.Context) bool {
	delivery, err := r.queue.Receive(ctx)

	switch {
	case ctx.Err() != nil:
		return false
	case err != nil:
		r.report(fmt.Errorf("relay: receive: %w", err))

		return sleep(ctx, r.limits.retry)
	default:
		r.route(delivery.Message(), delivery.Seq())

		// The message is in the connection's hands now. When Ack fails,
		// the queue delivers it again and the sequence check drops it.
		err = delivery.Ack(ctx)
		if err != nil {
			r.report(fmt.Errorf("relay: ack: %w", err))
		}

		return true
	}
}

// closeAll closes conns with code and reason, drainParallel at a time.
func closeAll(conns []*connection, code int, reason string) {
	limit := make(chan struct{}, drainParallel)

	for _, conn := range conns {
		limit <- struct{}{}

		go func() {
			defer func() { <-limit }()

			conn.close(code, reason)
		}()
	}
}

// stop marks the relay as draining and returns the open connections.
func (r *Relay) stop() []*connection {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.draining {
		r.draining = true
		close(r.stopped)

		if r.active == noTasks {
			close(r.idle)
		}
	}

	return slices.Collect(maps.Values(r.conns))
}

// open returns the open connections.
func (r *Relay) open() []*connection {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Collect(maps.Values(r.conns))
}

// begin counts one more request, or reports false while the relay drains.
func (r *Relay) begin() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.draining {
		return false
	}

	r.active++

	return true
}

// keep counts one more task that must end before a drain does, also while
// the relay drains. The caller runs inside a counted request.
func (r *Relay) keep() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.active++
}

// end counts one request or task less.
func (r *Relay) end() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.active--
	if r.active == noTasks && r.draining {
		close(r.idle)
	}
}

// add registers conn.
func (r *Relay) add(conn *connection) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.conns[conn.id] = conn
}

// remove unregisters conn. It reports false when conn was already gone.
func (r *Relay) remove(conn *connection) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.conns[conn.id] != conn {
		return false
	}

	delete(r.conns, conn.id)

	return true
}

// lookup returns the open connection with id, or nil.
func (r *Relay) lookup(id string) *connection {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.conns[id]
}

// serve moves the frames of one accepted socket until it closes, then
// publishes Closed.
func (r *Relay) serve(ctx context.Context, socket *ocppjws.Conn) {
	held := heldSlot(ctx)
	if held == nil || held.conn == nil {
		_ = socket.Close(codeInternalError, "")

		return
	}

	conn := held.conn
	conn.attach(socket)

	var helpers sync.WaitGroup

	done := make(chan struct{})

	helpers.Go(func() { conn.write(ctx, done) })
	helpers.Go(func() { r.watch(ctx, conn, done) })

	err := r.read(ctx, conn)

	close(done)
	helpers.Wait()

	if r.remove(conn) {
		code, reason := conn.closeStatus(err)
		closed(conn, code, reason)
	}
}

// read hands each frame of conn to its publisher, in order, until the
// socket ends. It returns the error that ended it.
func (r *Relay) read(ctx context.Context, conn *connection) error {
	for {
		data, err := conn.socket.Read(ctx)
		if err != nil {
			return fmt.Errorf("relay: read: %w", err)
		}

		// The receive time is the time of the frame for the core, also
		// when it waited in the queue (ocppapi Frame.received_at).
		msg := conn.envelope()
		msg.Body = &gateway.GatewayMessage_Frame{
			Frame: &gateway.Frame{Data: data, ReceivedAt: timestamppb.Now()},
		}

		hold(conn, msg, false)
		r.check(conn)
	}
}

// closed hands Closed for conn to its publisher, after its frames.
func closed(conn *connection, code int, reason string) {
	msg := conn.envelope()
	msg.Body = &gateway.GatewayMessage_Closed{
		Closed: &gateway.Closed{
			Code:   uint32(code), //nolint:gosec // RFC 6455 codes fit.
			Reason: reason,
		},
	}

	hold(conn, msg, true)
}

// encode turns msg into a queue message of conn's station.
func encode(conn *connection, msg *gateway.GatewayMessage) queue.Message {
	// A GatewayMessage of the generated code always encodes.
	body, _ := proto.Marshal(msg)

	return queue.Message{StationID: conn.station, Node: "", Body: body}
}

// route hands one message of the core to its connection.
func (r *Relay) route(msg queue.Message, seq int64) {
	var core gateway.CoreMessage

	err := proto.Unmarshal(msg.Body, &core)
	if err != nil {
		r.report(fmt.Errorf(
			"relay: decode message for station %q: %w", msg.StationID, err,
		))

		return
	}

	conn := r.lookup(core.GetConnectionId())
	if conn == nil || !conn.fresh(seq) {
		// The socket is already closed, or the message came twice.
		return
	}

	switch {
	case queue.StationKey(core.GetStationId()) !=
		queue.StationKey(conn.station):
		r.report(fmt.Errorf(
			"%w: connection %s is station %q, message names %q",
			ErrStationMismatch,
			conn.id,
			conn.station,
			core.GetStationId(),
		))
	case core.GetConnectResult() != nil:
		conn.answer(core.GetConnectResult())
	case core.GetSend() == nil && core.GetClose() == nil:
		r.report(fmt.Errorf("%w: connection %s", ErrEmptyMessage, conn.id))
	default:
		conn.push(&core)
	}
}

// report hands err to [Options.OnError].
func (r *Relay) report(err error) {
	if r.options.OnError != nil {
		r.options.OnError(err)
	}
}

// heldSlot returns the slot of the request behind ctx, or nil.
func heldSlot(ctx context.Context) *slot {
	held, ok := ctx.Value(slotKey{}).(*slot)
	if !ok {
		return nil
	}

	return held
}

// sleep waits for delay. It reports false when ctx ends first.
func sleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
