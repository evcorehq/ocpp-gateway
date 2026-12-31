package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/traceparent"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppws"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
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
	reasonConnectFailed  = "connect not published"
	reasonStationLeft    = "station left before the answer"
	reasonGatewayStops   = "gateway shutting down"
	reasonCoreAway       = "core unavailable"
	reasonNotReading     = "station does not read"
	reasonTooManyFrames  = "too many frames for the station"
)

// noTasks is the count of open requests and publishers of an idle relay.
const noTasks = 0

// one counts one request or connection more, and oneLess one less.
const (
	one     = 1
	oneLess = -1
)

// noTimeout is the zero [Options.ConnectTimeout]: use the default.
const noTimeout time.Duration = 0

// noPings turns off the pings of the gateway. The station pings on its
// WebSocketPingInterval and the gateway answers (OCPP-J 1.6 section 5.3).
const noPings time.Duration = 0

// ErrStationMismatch is logged on [Options.Logger] when the core
// sends a message whose operator or station id differs from the station of
// the connection it names. The relay drops the message.
var ErrStationMismatch = errors.New("relay: station id does not match")

// ErrEmptyMessage is logged on [Options.Logger] when the core sends
// a message with no body that the relay knows. The relay drops it.
var ErrEmptyMessage = errors.New("relay: message from the core is empty")

// Options change how a [Relay] works. The zero value is ready to use.
type Options struct {
	// Logger, when not nil, gets a line for each station that connects, is
	// refused or closes, and for each problem that the relay cannot return
	// to a caller: a failed Receive or Publish, a message from the
	// core that does not decode. The attribute "error" holds the error. No
	// line holds a frame or an Authorization header.
	Logger *slog.Logger

	// TracerProvider, when not nil, gets one trace for each connection
	// request, each frame and each close. The trace goes to the core in the
	// traceparent of the message, and the relay goes on with the trace of
	// each message of the core.
	TracerProvider trace.TracerProvider

	// MeterProvider, when not nil, gets the open connections, the
	// connection requests and the size of the frames. No metric names a
	// station.
	MeterProvider metric.MeterProvider

	// StationDomain is the domain whose subdomains are the slugs of the
	// operators, in lower case. Empty means that every station belongs to
	// the default operator.
	StationDomain string

	// ConnectTimeout is how long the relay holds an upgrade for the
	// ConnectResult of the core. Zero means [DefaultConnectTimeout].
	ConnectTimeout time.Duration

	// ReadLimit is the largest frame a station may send, in bytes. Zero
	// means the ocppws default, 1 MiB.
	ReadLimit int64
}

// Relay moves the frames of the station sockets to and from the queue. It
// is an [http.Handler] for the station listener.
//
// Run [Relay.Run] to beat and to apply the messages of the core, wait for
// [Relay.Ready] before the listener takes stations, and call [Relay.Drain]
// to stop. A Relay is safe for concurrent use.
type Relay struct {
	queue       ocppqueue.Queue
	ws          *ocppws.Handler
	conns       map[string]*connection
	stopped     chan struct{}
	idle        chan struct{}
	ready       chan struct{}
	instruments *instruments
	options     Options
	gatewayID   string
	boot        string
	ids         *uuidSource
	limits      limits
	active      int
	mu          sync.Mutex
	readyOnce   sync.Once
	draining    bool
}

// slotKey is the context key of the [slot] of one HTTP request.
type slotKey struct{}

// slot joins the accept step of one upgrade to its serve step. ocppws
// derives the context of the serve step from the request context, so both
// steps see the same slot.
type slot struct {
	// asked is the connection a station asked for, accepted or not.
	asked *connection
	// conn is the accepted connection.
	conn *connection
}

// New returns a relay for the gateway node gatewayID on queue. The node gets a
// new boot id, a UUID version 7 (ADR 0030 section 5), and reads the destination
// of that boot id. The caller closes queue after [Relay.Run] has returned.
func New(
	queue ocppqueue.Queue,
	gatewayID string,
	options Options,
) *Relay {
	if options.ConnectTimeout <= noTimeout {
		options.ConnectTimeout = DefaultConnectTimeout
	}

	relay := &Relay{
		queue:       queue,
		ws:          nil,
		conns:       make(map[string]*connection),
		stopped:     make(chan struct{}),
		idle:        make(chan struct{}),
		ready:       make(chan struct{}),
		instruments: newInstruments(options),
		options:     options,
		gatewayID:   gatewayID,
		boot:        "",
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

	relay.ws = &ocppws.Handler{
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
	held := &slot{asked: nil, conn: nil}
	ctx, answer := r.observe(request.Context(), writer, held)

	if !r.begin() {
		http.Error(answer, reasonGatewayStops, http.StatusServiceUnavailable)

		return
	}
	defer r.end()

	ctx = context.WithValue(ctx, slotKey{}, held)
	r.ws.ServeHTTP(answer, request.WithContext(ctx))

	// The core accepted the station, but the serve step never ran or the
	// upgrade closed at once: the core still needs to learn that the
	// socket is gone.
	if held.conn != nil && r.remove(held.conn) {
		code, reason := held.conn.closeStatus(nil)
		r.closed(ctx, held.conn, code, reason)
	}
}

// Ready is closed once the node's first beat is on the queue. Open the
// station listener only then, so no station connects before the core can
// know the node.
func (r *Relay) Ready() <-chan struct{} {
	return r.ready
}

// Run beats for the node and applies the messages of the core until ctx
// ends: ConnectResult, FrameHandled, Send and Close. A failed Receive or beat
// is logged on [Options.Logger] and tried again, so a queue that
// comes back is used again. Run returns nil when ctx ends.
func (r *Relay) Run(ctx context.Context) error {
	var beats sync.WaitGroup

	beats.Go(func() { r.beat(ctx) })

	own := gateway.NodeDestination(r.gatewayID, r.boot)

	for r.receive(ctx, own) {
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

// receive applies the next message of the core on destination. It reports
// false when ctx has ended.
func (r *Relay) receive(ctx context.Context, destination string) bool {
	delivery, err := r.queue.Receive(ctx, destination)

	switch {
	case ctx.Err() != nil:
		return false
	case err != nil:
		r.report(ctx, fmt.Errorf("relay: receive: %w", err))

		return sleep(ctx, r.limits.retry)
	default:
		r.route(ctx, delivery)

		// The message is in the connection's hands now. When Ack fails,
		// the queue delivers it again and the check of its id drops it.
		err = delivery.Ack(ctx)
		if err != nil {
			r.report(ctx, fmt.Errorf("relay: ack: %w", err))
		}

		return true
	}
}

// closeAll starts the close of conns with code and reason. It does not wait: a
// station that is silent holds its close for 5 seconds, and the others must not
// wait for it.
func closeAll(conns []*connection, code int, reason string) {
	for _, conn := range conns {
		go conn.close(code, reason)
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

// add registers conn. A drain that began after the request came in did not see
// it, so its socket closes with the close code of the drain.
func (r *Relay) add(conn *connection) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.draining {
		conn.setCloseStatus(codeGoingAway, reasonGatewayStops)
	}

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
func (r *Relay) serve(ctx context.Context, socket *ocppws.Conn) {
	held := heldSlot(ctx)
	if held == nil || held.conn == nil {
		_ = socket.Close(codeInternalError, "")

		return
	}

	// The span of the connection request has ended: the work of the open
	// socket does not belong to it.
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})

	conn := held.conn
	conn.attach(socket)

	r.instruments.opened(ctx, conn.agreed(), one)
	defer r.instruments.opened(ctx, conn.agreed(), oneLess)

	var helpers sync.WaitGroup

	done := make(chan struct{})

	helpers.Go(func() { r.write(ctx, conn, done) })
	helpers.Go(func() { r.watch(conn, done) })

	err := r.read(ctx, conn)

	close(done)
	helpers.Wait()

	if r.remove(conn) {
		code, reason := conn.closeStatus(err)
		r.closed(ctx, conn, code, reason)
	}

	discard(conn.take())
}

// write sends the messages of the core to the socket of conn in order until
// done closes or a Close of the core closes the socket.
func (r *Relay) write(
	ctx context.Context,
	conn *connection,
	done <-chan struct{},
) {
	for {
		select {
		case <-done:
			return
		case <-conn.wake:
		}

		if !r.deliver(ctx, conn, conn.take()) {
			return
		}
	}
}

// deliver applies msgs to the socket in order. It reports false once the
// socket is closing.
func (r *Relay) deliver(
	ctx context.Context,
	conn *connection,
	msgs []outgoing,
) bool {
	for index, next := range msgs {
		if !r.apply(ctx, conn, next) {
			discard(msgs[index+afterFirst:])

			return false
		}
	}

	return true
}

// apply writes one Send to the socket or closes it. It reports false once the
// socket is closing.
func (r *Relay) apply(
	ctx context.Context,
	conn *connection,
	next outgoing,
) bool {
	defer next.span.End()

	if closing := next.msg.GetClose(); closing != nil {
		next.span.SetAttributes(closeCodeKey.Int(int(closing.GetCode())))
		conn.close(int(closing.GetCode()), closing.GetReason())

		return false
	}

	data := next.msg.GetSend().GetData()
	next.span.SetAttributes(sizeKey.Int(len(data)))

	err := conn.send(ctx, data, r.limits.write)
	if err != nil {
		fail(next.span, "socket write failed")

		return false
	}

	r.instruments.frame(
		trace.ContextWithSpan(ctx, next.span), toStation, len(data),
	)

	return true
}

// read hands each frame of conn to its publisher, in order, until the
// socket ends. It returns the error that ended it.
func (r *Relay) read(ctx context.Context, conn *connection) error {
	for {
		data, err := conn.socket.Read(ctx)
		if err != nil {
			return fmt.Errorf("relay: read: %w", err)
		}

		msg := conn.envelope()
		msg.Body = &gateway.GatewayMessage_Frame{Frame: conn.frame(data)}

		r.instruments.frame(ctx, fromStation, len(data))

		frameCtx, span := r.instruments.start(
			ctx, conn, spanFrame, sizeKey.Int(len(data)),
		)
		hold(frameCtx, conn, msg, span, false)
		r.check(conn)
	}
}

// closed logs that the socket of conn is gone and tells the core.
func (r *Relay) closed(
	ctx context.Context, conn *connection, code int, reason string,
) {
	ctx = r.holdClosed(ctx, conn, code, reason)

	r.instruments.logger.With(conn.logAttrs()...).InfoContext(
		ctx, "station closed", logCloseCode, code, logCloseReason, reason,
	)
}

// holdClosed hands Closed for conn to its publisher, after its frames. It
// returns the context of its trace.
func (r *Relay) holdClosed(
	ctx context.Context, conn *connection, code int, reason string,
) context.Context {
	msg := conn.envelope()
	msg.Body = &gateway.GatewayMessage_Closed{
		Closed: &gateway.Closed{
			Code:   uint32(code), //nolint:gosec // RFC 6455 codes fit.
			Reason: reason,
		},
	}

	ctx, span := r.instruments.start(
		ctx, conn, spanClosed, closeCodeKey.Int(code),
	)
	hold(ctx, conn, msg, span, true)

	return ctx
}

// route hands one message of the core to its connection.
func (r *Relay) route(ctx context.Context, delivery ocppqueue.Delivery) {
	var core gateway.CoreMessage

	msg := delivery.Message()

	err := proto.Unmarshal(msg.Body, &core)
	if err != nil {
		r.report(ctx, fmt.Errorf(
			"relay: decode message for %q: %w", msg.Key, err,
		))

		return
	}

	ctx = traceparent.NewContext(ctx, core.GetTraceparent())

	conn := r.lookup(core.GetConnectionId())
	if conn == nil || !conn.fresh(delivery.ID()) {
		// The socket is already closed, or the message came twice.
		return
	}

	key := gateway.StationKey(core.GetOperatorSlug(), core.GetStationId())

	switch {
	case key != conn.key():
		r.report(ctx, fmt.Errorf(
			"%w: connection %s is station %q, message names %q",
			ErrStationMismatch,
			conn.id,
			conn.key(),
			key,
		))
	case core.GetConnectResult() != nil:
		conn.answer(core.GetConnectResult())
	case core.GetFrameHandled() != nil:
		conn.handled(core.GetFrameHandled().GetNumber())
	case core.GetSend() == nil && core.GetClose() == nil:
		r.report(ctx,
			fmt.Errorf("%w: connection %s", ErrEmptyMessage, conn.id))
	default:
		conn.push(outgoing{
			msg: &core, span: r.instruments.resume(ctx, conn, &core),
		})
	}
}

// report logs err on [Options.Logger].
func (r *Relay) report(ctx context.Context, err error) {
	r.instruments.logger.WarnContext(ctx, "relay",
		logGateway, r.gatewayID, logError, err)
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
