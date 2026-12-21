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

	ocppgateway "github.com/evcorehq/ocpp-gateway"
	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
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
	reasonGatewayStops   = "gateway shutting down"
	reasonCoreAway       = "core unavailable"
	reasonTooManyFrames  = "too many frames for the station"
)

// noRequests is the count of open requests of an idle relay.
const noRequests = 0

// noTimeout is the zero [Options.ConnectTimeout]: use the default.
const noTimeout time.Duration = 0

// noPings turns off the pings of the gateway. The station pings on its
// WebSocketPingInterval and the gateway answers (OCPP-J 1.6 section 5.3).
const noPings time.Duration = 0

// receiveRetryDelay is the pause after a failed [ocppgateway.Queue.Receive]
// before the relay asks again.
const receiveRetryDelay = time.Second

// closedPublishTimeout bounds the publish of Closed after the socket ended,
// when the context of the connection is already gone.
const closedPublishTimeout = 10 * time.Second

// drainParallel is how many sockets [Relay.Drain] closes at a time. Each
// close waits up to 5 seconds for the close frame of the station.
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
	// cannot return to a caller: a failed Receive, a message from the core
	// that does not decode, a failed publish. It must not block. The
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
// Run [Relay.Run] to apply the messages of the core, and [Relay.Drain] to
// stop. A Relay is safe for concurrent use.
type Relay struct {
	queue     ocppgateway.Queue
	options   Options
	ws        *ocppjws.Handler
	gatewayID string

	stopped chan struct{}
	idle    chan struct{}
	conns   map[string]*connection

	mu       sync.Mutex
	active   int
	draining bool
}

// slotKey is the context key of the [slot] of one HTTP request.
type slotKey struct{}

// slot joins the accept step of one upgrade to its serve step. ocppj-ws
// derives the context of the serve step from the request context, so both
// steps see the same slot.
type slot struct {
	conn *connection
}

// New returns a relay that publishes to queue as the gateway node
// gatewayID.
func New(
	queue ocppgateway.Queue,
	gatewayID string,
	options Options,
) *Relay {
	if options.ConnectTimeout <= noTimeout {
		options.ConnectTimeout = DefaultConnectTimeout
	}

	relay := &Relay{
		queue:     queue,
		options:   options,
		ws:        nil,
		gatewayID: gatewayID,
		stopped:   make(chan struct{}),
		idle:      make(chan struct{}),
		conns:     make(map[string]*connection),
		mu:        sync.Mutex{},
		active:    noRequests,
		draining:  false,
	}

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
		r.publishClosed(ctx, held.conn, code, reason)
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

// Run applies the messages of the core until ctx ends: ConnectResult,
// Send and Close. A failed Receive is reported through [Options.OnError]
// and tried again after a short pause, so a queue that comes back is used
// again. Run returns nil when ctx ends.
func (r *Relay) Run(ctx context.Context) error {
	for r.receive(ctx) {
	}

	return nil
}

// Drain stops the relay. It refuses every new upgrade, closes each open
// socket with 1001 Going Away and waits until every connection has ended
// and its Closed is published. It returns an error when ctx ends first.
func (r *Relay) Drain(ctx context.Context) error {
	limit := make(chan struct{}, drainParallel)

	for _, conn := range r.stop() {
		limit <- struct{}{}

		go func() {
			defer func() { <-limit }()

			conn.close(codeGoingAway, reasonGatewayStops)
		}()
	}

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
	msg, err := r.queue.Receive(ctx)

	switch {
	case ctx.Err() != nil:
		return false
	case err != nil:
		r.report(fmt.Errorf("relay: receive: %w", err))

		return sleep(ctx, receiveRetryDelay)
	default:
		r.route(msg)

		return true
	}
}

// stop marks the relay as draining and returns the open connections.
func (r *Relay) stop() []*connection {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.draining {
		r.draining = true
		close(r.stopped)

		if r.active == noRequests {
			close(r.idle)
		}
	}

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

// end counts one request less.
func (r *Relay) end() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.active--
	if r.active == noRequests && r.draining {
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

// accept publishes Connect and waits for the ConnectResult of the core.
func (r *Relay) accept(
	ctx context.Context,
	handshake ocppjws.Handshake,
) (string, error) {
	held := heldSlot(ctx)
	if held == nil {
		return "", &ocppjws.RefusalError{
			StatusCode: http.StatusInternalServerError,
		}
	}

	conn := newConnection(handshake.Identity, newUUIDv7(time.Now()))
	r.add(conn)

	err := r.publish(ctx, conn, &gateway.GatewayMessage{
		StationId:    conn.station,
		ConnectionId: conn.id,
		Body: &gateway.GatewayMessage_Connect{
			Connect: r.connectMessage(handshake),
		},
	})
	if err != nil {
		r.remove(conn)

		return "", &ocppjws.RefusalError{
			StatusCode: http.StatusServiceUnavailable,
		}
	}

	return r.await(ctx, held, conn)
}

// await waits for the ConnectResult of conn and turns it into the answer of
// the upgrade.
func (r *Relay) await(
	ctx context.Context,
	held *slot,
	conn *connection,
) (string, error) {
	timer := time.NewTimer(r.options.ConnectTimeout)
	defer timer.Stop()

	var result *gateway.ConnectResult

	select {
	case result = <-conn.result:
	case <-timer.C:
	case <-r.stopped:
	case <-ctx.Done():
	}

	if result.GetAccepted() != nil {
		subprotocol := result.GetAccepted().GetSubprotocol()
		if subprotocol == "" {
			conn.setCloseStatus(codeProtocolError, reasonNoSubprotocol)
		}

		held.conn = conn

		return subprotocol, nil
	}

	r.remove(conn)

	if result.GetRefused() != nil {
		return "", &ocppjws.RefusalError{
			StatusCode: int(result.GetRefused().GetHttpStatus()),
		}
	}

	// No answer: the core may still have opened a session for this
	// connection, so it learns that the socket never opened.
	r.publishClosed(ctx, conn, codeAbnormalClosure, reasonConnectTimeout)

	return "", &ocppjws.RefusalError{
		StatusCode: http.StatusServiceUnavailable,
	}
}

// connectMessage builds Connect from the facts of the HTTP request.
func (r *Relay) connectMessage(handshake ocppjws.Handshake) *gateway.Connect {
	var certificates [][]byte

	if handshake.TLS != nil {
		for _, certificate := range handshake.TLS.PeerCertificates {
			certificates = append(certificates, certificate.Raw)
		}
	}

	return &gateway.Connect{
		GatewayId:          r.gatewayID,
		Subprotocols:       handshake.Subprotocols,
		Tls:                handshake.TLS != nil,
		ClientCertificates: certificates,
		Authorization:      handshake.Authorization,
	}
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

	var writer sync.WaitGroup

	done := make(chan struct{})

	writer.Go(func() { conn.write(ctx, done) })

	err := r.read(ctx, conn)

	close(done)
	writer.Wait()

	if r.remove(conn) {
		code, reason := conn.closeStatus(err)
		r.publishClosed(ctx, conn, code, reason)
	}
}

// read publishes each frame of conn in order until the socket ends. It
// returns the error that ended it.
func (r *Relay) read(ctx context.Context, conn *connection) error {
	for {
		data, err := conn.socket.Read(ctx)
		if err != nil {
			return fmt.Errorf("relay: read: %w", err)
		}

		err = r.publish(ctx, conn, &gateway.GatewayMessage{
			StationId:    conn.station,
			ConnectionId: conn.id,
			Body: &gateway.GatewayMessage_Frame{
				Frame: &gateway.Frame{Data: data},
			},
		})
		if err != nil {
			// The frame cannot reach the core, and a later frame must not
			// overtake it, so the socket closes and the station connects
			// again (ADR 0030 section 2).
			conn.close(codeInternalError, reasonCoreAway)
		}
	}
}

// publishClosed publishes Closed for conn. It still publishes when ctx has
// ended, within closedPublishTimeout.
func (r *Relay) publishClosed(
	ctx context.Context,
	conn *connection,
	code int,
	reason string,
) {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), closedPublishTimeout,
	)
	defer cancel()

	_ = r.publish(ctx, conn, &gateway.GatewayMessage{
		StationId:    conn.station,
		ConnectionId: conn.id,
		Body: &gateway.GatewayMessage_Closed{
			Closed: &gateway.Closed{
				Code:   uint32(code), //nolint:gosec // RFC 6455 codes fit.
				Reason: reason,
			},
		},
	})
}

// publish encodes msg and puts it on the queue. A failure is also reported
// through [Options.OnError].
func (r *Relay) publish(
	ctx context.Context,
	conn *connection,
	msg *gateway.GatewayMessage,
) error {
	body, err := proto.Marshal(msg)
	if err == nil {
		err = r.queue.Publish(ctx, ocppgateway.Message{
			StationID: conn.station,
			Body:      body,
		})
	}

	if err != nil {
		err = fmt.Errorf(
			"relay: publish for station %q connection %s: %w",
			conn.station, conn.id, err,
		)
		r.report(err)

		return err
	}

	return nil
}

// route hands one message of the core to its connection.
func (r *Relay) route(msg ocppgateway.Message) {
	var core gateway.CoreMessage

	err := proto.Unmarshal(msg.Body, &core)
	if err != nil {
		r.report(fmt.Errorf(
			"relay: decode message for station %q: %w", msg.StationID, err,
		))

		return
	}

	conn := r.lookup(core.GetConnectionId())
	if conn == nil {
		// The socket is already closed: the message has no one to reach.
		return
	}

	if core.GetStationId() != conn.station {
		r.report(fmt.Errorf(
			"%w: connection %s is station %q, message names %q",
			ErrStationMismatch,
			conn.id,
			conn.station,
			core.GetStationId(),
		))

		return
	}

	if result := core.GetConnectResult(); result != nil {
		conn.answer(result)

		return
	}

	if core.GetSend() == nil && core.GetClose() == nil {
		r.report(fmt.Errorf(
			"%w: connection %s", ErrEmptyMessage, conn.id,
		))

		return
	}

	conn.push(&core)
}

// report hands err to [Options.OnError].
func (r *Relay) report(err error) {
	if r.options.OnError != nil {
		r.options.OnError(err)
	}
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
