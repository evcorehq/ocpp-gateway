//go:build !unit && !integration

package relay_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/relay"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
	"google.golang.org/protobuf/proto"
)

const (
	testTimeout    = 5 * time.Second
	connectTimeout = 200 * time.Millisecond
	gatewayID      = "gateway-1"
	stationID      = "CP001"
	stationPath    = "/ocpp/" + stationID
	ocpp16         = "ocpp1.6"
	ocpp201        = "ocpp2.0.1"
	errorBuffer    = 64
	signalBuffer   = 1
	notProtobuf    = 0xff
	byeReason      = "bye"
	dialFailed     = "dial: %v"
	defaultLimit   = 0
	noFails        = 0
	oneLess        = -1
	oneFail        = 1
	// The recovery tests use short limits. ADR 0030 says 30 seconds and 16
	// frames; the rules are the same.
	shortAge    = 300 * time.Millisecond
	longAge     = time.Minute
	shortBeat   = 300 * time.Millisecond
	manyFrames  = 1000
	threeFrames = 3
	// manyHandled frames, one each pingGap, pass both the age limit and the
	// count limit of TestRecovery_handledFramesDoNotCount.
	manyHandled = 10
	firstNumber = 1
	// A pause shorter than every short limit, so nothing closes in it.
	coreAway = 100 * time.Millisecond
	// restartGap is longer than the millisecond of a UUID version 7, so
	// the ids of the new process sort after those of the old one.
	restartGap = 5 * time.Millisecond
	// authorization is a Basic Authorization header (RFC 7617), as a
	// station of security profile 1 sends it.
	authorizationHeader = "Authorization"
	authorization       = "Basic Q1AwMTpzZWNyZXQ="
	// codeAbnormalClosure is the close code when no close frame was
	// exchanged (RFC 6455 section 7.1.5). It never goes on the wire.
	codeAbnormalClosure = 1006

	// bootNotificationCall and bootNotificationCallResult are the examples
	// of OCPP-J 1.6 sections 4.2.1 and 4.2.2. heartbeatCall has the same
	// form. The relay never reads a frame, so the other tests move plain
	// text.
	bootNotificationCall = `[2,"19223201","BootNotification",` +
		`{"chargePointVendor":"VendorX",` +
		`"chargePointModel":"SingleSocketCharger"}]`
	bootNotificationCallResult = `[3,"19223201",{"status":"Accepted",` +
		`"currentTime":"2013-02-01T20:53:32.486Z","heartbeatInterval":300}]`
	heartbeatCall = `[2,"19223202","Heartbeat",{}]`
	threePings    = 3
	pingGap       = 50 * time.Millisecond
	stationFrame  = "frame from the station"
	stationFrame1 = "frame from the station 1"
	stationFrame2 = "frame from the station 2"
	coreFrame     = "frame from the core"
	coreFrame1    = "frame from the core 1"
	coreFrame2    = "frame from the core 2"
	readMismatch  = "station read %q, want %q"
)

var errQueueDown = errors.New("queue down")

// flakyQueue is a memory queue that the test can take down, like a lost
// server. While down, every call fails. failAcks makes the next Acks fail, so
// the broker delivers again.
type flakyQueue struct {
	*memory.Queue

	down     atomic.Bool
	failAcks atomic.Int32
	// lostReply makes the next Publish store its message and fail.
	lostReply atomic.Bool
	// gate holds every Publish while the test has it locked.
	gate sync.RWMutex
}

func (e *flakyQueue) Publish(
	ctx context.Context, destination string, msg ocppqueue.Message,
) error {
	e.gate.RLock()
	defer e.gate.RUnlock()

	if e.down.Load() {
		return errQueueDown
	}

	err := e.Queue.Publish(ctx, destination, msg)
	if err == nil && e.lostReply.Swap(false) {
		return errQueueDown
	}

	return err //nolint:wrapcheck // Test double.
}

//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func (e *flakyQueue) Receive(
	ctx context.Context, destination string,
) (ocppqueue.Delivery, error) {
	if e.down.Load() {
		return nil, errQueueDown
	}

	delivery, err := e.Queue.Receive(ctx, destination)
	if err != nil {
		return nil, err //nolint:wrapcheck // Test double.
	}

	return &flakyDelivery{Delivery: delivery, end: e}, nil
}

// flakyDelivery fails Ack while its end says so, and gives the message
// back, as a backend does when Ack fails.
type flakyDelivery struct {
	ocppqueue.Delivery

	end *flakyQueue
}

func (d *flakyDelivery) Ack(ctx context.Context) error {
	if d.end.failAcks.Add(oneLess) >= noFails {
		_ = d.Release(ctx)

		return errQueueDown
	}

	return d.Delivery.Ack(ctx) //nolint:wrapcheck // Test double.
}

// harness is one relay behind a test HTTP server, on a memory broker. The
// test plays the core on core, another queue of the broker. boot is the boot id
// of the last message of the relay.
type harness struct {
	broker *memory.Broker
	core   *memory.Queue
	end    *flakyQueue
	boot   string
	relay  *relay.Relay
	server *httptest.Server
	errs   chan error
	record *recorder
	stop   func()
}

// newHarness starts a relay with the limits of ADR 0030, or shorter ones
// when shorten is not nil.
func newHarness(t *testing.T, shorten func(*relay.Relay)) *harness {
	t.Helper()

	return startRelay(t, memory.NewBroker(), shorten)
}

// startRelay starts a relay for gatewayID on broker and waits until it is
// ready.
func startRelay(
	t *testing.T,
	broker *memory.Broker,
	shorten func(*relay.Relay),
) *harness {
	t.Helper()

	end := &flakyQueue{
		Queue:     broker.Open(),
		down:      atomic.Bool{},
		failAcks:  atomic.Int32{},
		lostReply: atomic.Bool{},
		gate:      sync.RWMutex{},
	}
	errs := make(chan error, errorBuffer)
	record := newRecorder()
	gatewayRelay := relay.New(end, gatewayID, relay.Options{
		Logger:         record.logger(errs),
		TracerProvider: record.tracers,
		MeterProvider:  record.meters,
		StationDomain:  stationDomain,
		ConnectTimeout: connectTimeout,
		ReadLimit:      defaultLimit,
	})

	if shorten != nil {
		shorten(gatewayRelay)
	}

	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error, signalBuffer)

	go func() { ran <- gatewayRelay.Run(ctx) }()

	select {
	case <-gatewayRelay.Ready():
	case <-time.After(testTimeout):
		t.Fatal("relay not ready")
	}

	server := httptest.NewServer(gatewayRelay)
	stop := stopper(t, server, cancel, ran)

	t.Cleanup(stop)

	return &harness{
		broker: broker,
		core:   broker.Open(),
		end:    end,
		boot:   "",
		relay:  gatewayRelay,
		server: server,
		errs:   errs,
		record: record,
		stop:   stop,
	}
}

// stopper returns the function that stops one relay process once: it
// closes its listener, ends Run and checks its result.
func stopper(
	t *testing.T,
	server *httptest.Server,
	cancel context.CancelFunc,
	ran <-chan error,
) func() {
	t.Helper()

	var stopped atomic.Bool

	return func() {
		if stopped.Swap(true) {
			return
		}

		server.Close()
		cancel()

		err := <-ran
		if err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
	}
}

// fromGateway returns the next message about a station that the relay
// published, and ends it as the core does: a Frame gets its FrameHandled before
// the Ack.
func (link *harness) fromGateway(t *testing.T) *gateway.GatewayMessage {
	t.Helper()

	delivery, msg := link.receive(t)

	if number := msg.GetFrame().GetNumber(); number > noFails {
		link.toGateway(t, frameHandled(msg, number))
	}

	err := delivery.Ack(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	return msg
}

// receive takes the next message about a station. It applies every heartbeat
// before it.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func (link *harness) receive(
	t *testing.T,
) (ocppqueue.Delivery, *gateway.GatewayMessage) {
	t.Helper()

	for {
		delivery, input := link.next(t)

		if input.GetNodeHeartbeat() == nil {
			return delivery, input.GetGatewayMessage()
		}

		err := delivery.Ack(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}
}

// next takes the next message for the core and checks its key.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func (link *harness) next(
	t *testing.T,
) (ocppqueue.Delivery, *gateway.CoreInput) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	delivery, err := link.core.Receive(ctx, gateway.CoreDestination)
	if err != nil {
		t.Fatalf("no message from the gateway: %v", err)
	}

	var input gateway.CoreInput

	err = proto.Unmarshal(delivery.Message().Body, &input)
	if err != nil {
		t.Fatalf("decode published message: %v", err)
	}

	msg := input.GetGatewayMessage()
	want, boot := gateway.StationKey(msg.GetOperatorSlug(), msg.GetStationId()),
		msg.GetBootId()

	if beat := input.GetNodeHeartbeat(); beat != nil {
		want, boot = gateway.NodeKey(beat.GetGatewayId()), beat.GetBootId()
	}

	if got := delivery.Message().Key; got != want || boot == "" {
		t.Fatalf("key %q and boot id %q, want key %q", got, boot, want)
	}

	link.boot = boot

	return delivery, &input
}

// toGateway publishes msg as the core, to the node that sent the last message.
func (link *harness) toGateway(t *testing.T, msg *gateway.CoreMessage) {
	t.Helper()

	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}

	link.publish(t, ocppqueue.Message{
		Key: gateway.StationKey(
			msg.GetOperatorSlug(), msg.GetStationId(),
		),
		Body: body,
	})
}

// publish puts msg on the destination of the node.
func (link *harness) publish(t *testing.T, msg ocppqueue.Message) {
	t.Helper()

	err := link.core.Publish(
		t.Context(), gateway.NodeDestination(gatewayID, link.boot), msg,
	)
	if err != nil {
		t.Fatal(err)
	}
}

// dialResult is the outcome of one station dial.
type dialResult struct {
	conn     *websocket.Conn
	response *http.Response
	err      error
}

// dial starts a station connection to path, with header and the offered
// subprotocols. It completes when the core answers.
func (link *harness) dial(
	path string,
	header http.Header,
	subprotocols ...string,
) <-chan dialResult {
	return link.dialHost("", path, header, subprotocols...)
}

// dialHost is dial with the host name that the station connects to. Empty is
// the address of the test server.
func (link *harness) dialHost(
	host, path string,
	header http.Header,
	subprotocols ...string,
) <-chan dialResult {
	done := make(chan dialResult, signalBuffer)
	url := "ws" + strings.TrimPrefix(link.server.URL, "http") + path

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()

		//nolint:bodyclose // websocket.Dial owns the body.
		conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{
			HTTPClient:           nil,
			HTTPHeader:           header,
			Host:                 host,
			Subprotocols:         subprotocols,
			CompressionMode:      websocket.CompressionDisabled,
			CompressionThreshold: defaultLimit,
			OnPingReceived:       nil,
			OnPongReceived:       nil,
		})
		done <- dialResult{conn: conn, response: response, err: err}
	}()

	return done
}

// accepted is the ConnectResult that completes the upgrade.
func accepted(connect *gateway.GatewayMessage) *gateway.CoreMessage {
	return &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body: &gateway.CoreMessage_ConnectResult{
			ConnectResult: &gateway.ConnectResult{
				Result: &gateway.ConnectResult_Accepted{
					Accepted: &gateway.Accepted{Subprotocol: ocpp16},
				},
			},
		},
	}
}

// send is a Send of the core for the connection of connect.
func send(connect *gateway.GatewayMessage, data string) *gateway.CoreMessage {
	return &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body: &gateway.CoreMessage_Send{
			Send: &gateway.Send{Data: []byte(data)},
		},
	}
}

// frameHandled says that the core is done with frame number of the connection
// of msg.
func frameHandled(
	msg *gateway.GatewayMessage, number uint64,
) *gateway.CoreMessage {
	return &gateway.CoreMessage{
		OperatorSlug: msg.GetOperatorSlug(),
		StationId:    msg.GetStationId(),
		ConnectionId: msg.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body: &gateway.CoreMessage_FrameHandled{
			FrameHandled: &gateway.FrameHandled{Number: number},
		},
	}
}

// open connects a station and returns its socket and Connect.
func (link *harness) open(
	t *testing.T,
) (*websocket.Conn, *gateway.GatewayMessage) {
	t.Helper()

	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)
	link.toGateway(t, accepted(connect))

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	return result.conn, connect
}

func readText(t *testing.T, conn *websocket.Conn) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("station read: %v", err)
	}

	return string(data)
}

func writeText(t *testing.T, conn *websocket.Conn, text string) {
	t.Helper()

	err := conn.Write(t.Context(), websocket.MessageText, []byte(text))
	if err != nil {
		t.Fatalf("station write: %v", err)
	}
}

// wantFrame checks that msg is a Frame of the connection of connect with
// text.
func wantFrame(
	t *testing.T,
	msg, connect *gateway.GatewayMessage,
	text string,
) {
	t.Helper()

	got := string(msg.GetFrame().GetData())
	if got != text {
		t.Errorf("Frame = %q, want %q", got, text)
	}

	if msg.GetConnectionId() != connect.GetConnectionId() ||
		msg.GetGatewayId() != gatewayID || msg.GetSubprotocol() != ocpp16 {
		t.Errorf("Frame envelope = %q %q %q, want %q %q %q",
			msg.GetConnectionId(), msg.GetGatewayId(), msg.GetSubprotocol(),
			connect.GetConnectionId(), gatewayID, ocpp16)
	}

	received := msg.GetFrame().GetReceivedAt().AsTime()
	if time.Since(received) > testTimeout {
		t.Errorf("Frame received_at = %v, want the time of the read",
			received)
	}
}

// wantClosed checks that msg is Closed with code.
func wantClosed(
	t *testing.T,
	msg, connect *gateway.GatewayMessage,
	code uint32,
) {
	t.Helper()

	if msg.GetClosed() == nil {
		t.Fatalf("message = %v, want Closed", msg)
	}

	if msg.GetConnectionId() != connect.GetConnectionId() {
		t.Errorf("Closed connection id = %q, want %q",
			msg.GetConnectionId(), connect.GetConnectionId())
	}

	if got := msg.GetClosed().GetCode(); got != code {
		t.Errorf("Closed code = %d, want %d", got, code)
	}
}

// wantCloseStatus checks that the station's next read ends with code.
func wantCloseStatus(
	t *testing.T,
	conn *websocket.Conn,
	code websocket.StatusCode,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	_, _, err := conn.Read(ctx)
	if got := websocket.CloseStatus(err); got != code {
		t.Errorf("station close status = %d (%v), want %d", got, err, code)
	}
}

// wantOpen checks that the station's socket is still open: a ping gets
// its pong. The socket takes no more reads afterwards.
func wantOpen(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	// coder/websocket reads the pong only while something reads.
	conn.CloseRead(context.WithoutCancel(ctx))

	err := conn.Ping(ctx)
	if err != nil {
		t.Errorf("station socket is not open: %v", err)
	}
}

// Connect carries the facts of the HTTP request: the gateway node, the
// offered subprotocols in order (OCPP-J 1.6 section 3.1.2) and the
// Authorization header (Security Whitepaper, security profile 1).
func TestConnectCarriesTheRequestFacts(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	dialed := link.dial(
		"/ocpp/CP%2F01",
		http.Header{authorizationHeader: {authorization}},
		ocpp201, ocpp16,
	)

	msg := link.fromGateway(t)
	wantConnectFacts(t, msg)
	link.toGateway(t, accepted(msg))

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	_ = result.conn.CloseNow()
}

// An HTTP header can hold bytes that are not UTF-8, and Protocol Buffers text
// can't. The station gets 503 at once and the core gets nothing.
func TestConnectRefusesTextThatIsNotUTF8(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	result := <-link.dial(
		stationPath, http.Header{authorizationHeader: {"Basic \xff"}}, ocpp16,
	)
	if result.err == nil ||
		result.response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("dial: %v, want 503", result.err)
	}

	// The next message of the core is the Connect of the next station.
	link.open(t)
}

// wantConnectFacts checks the Connect of TestConnectCarriesTheRequestFacts.
func wantConnectFacts(t *testing.T, msg *gateway.GatewayMessage) {
	t.Helper()

	connect := msg.GetConnect()

	if msg.GetStationId() != "CP/01" {
		t.Errorf("station id = %q, want the decoded %q",
			msg.GetStationId(), "CP/01")
	}

	if msg.GetConnectionId() == "" {
		t.Error("connection id is empty")
	}

	wantConnectEnvelope(t, msg)

	got := strings.Join(connect.GetSubprotocols(), ",")
	if got != ocpp201+","+ocpp16 {
		t.Errorf("subprotocols = %q, want the station's order", got)
	}

	if connect.GetAuthorization() != authorization {
		t.Errorf("authorization = %q", connect.GetAuthorization())
	}

	if connect.GetTls() || connect.GetClientCertificates() != nil {
		t.Error("plain ws connection reports TLS facts")
	}
}

// wantConnectEnvelope checks the envelope of a Connect: the node, and no
// subprotocol yet, since the core has agreed to none (ADR 0030 section 1).
func wantConnectEnvelope(t *testing.T, msg *gateway.GatewayMessage) {
	t.Helper()

	if msg.GetGatewayId() != gatewayID {
		t.Errorf("gateway id = %q, want %q", msg.GetGatewayId(), gatewayID)
	}

	if msg.GetSubprotocol() != "" {
		t.Errorf("Connect subprotocol = %q, want empty: none is agreed yet",
			msg.GetSubprotocol())
	}
}

// Frames move unread and in order in both directions, and Closed reports
// the close code of the station (RFC 6455 section 7.4.1).
func TestFramesMoveInBothDirections(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)

	for _, text := range []string{stationFrame1, stationFrame2} {
		writeText(t, conn, text)
		wantFrame(t, link.fromGateway(t), connect, text)
	}

	link.toGateway(t, send(connect, coreFrame))

	if got := readText(t, conn); got != coreFrame {
		t.Errorf(readMismatch, got, coreFrame)
	}

	err := conn.Close(websocket.StatusNormalClosure, byeReason)
	if err != nil {
		t.Fatal(err)
	}

	closed := link.fromGateway(t)
	wantClosed(t, closed, connect, uint32(websocket.StatusNormalClosure))

	if closed.GetClosed().GetReason() != byeReason {
		t.Errorf("Closed reason = %q, want %q",
			closed.GetClosed().GetReason(), byeReason)
	}
}

// Each socket gets a new connection id, also for the same station, and
// the ids sort by time: UUID version 7 (ADR 0030 section 1).
func TestEachSocketGetsANewConnectionID(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	_, first := link.open(t)
	_, second := link.open(t)

	if first.GetConnectionId() == second.GetConnectionId() {
		t.Errorf("both sockets have connection id %q",
			first.GetConnectionId())
	}

	if second.GetConnectionId() < first.GetConnectionId() {
		t.Error("the later connection id sorts first")
	}
}

// The core refuses with an HTTP status, for example 404 for an unknown
// station (OCPP-J 1.6 section 3.2).
func TestRefusedUsesTheStatusOfTheCore(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	link.toGateway(t, &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body: &gateway.CoreMessage_ConnectResult{
			ConnectResult: &gateway.ConnectResult{
				Result: &gateway.ConnectResult_Refused{
					Refused: &gateway.Refused{HttpStatus: http.StatusNotFound},
				},
			},
		},
	})

	result := <-dialed
	if result.err == nil {
		t.Fatal("dial succeeded, want a refusal")
	}

	if result.response.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", result.response.StatusCode)
	}
}

// With no subprotocol agreed, the upgrade completes without the header and
// the socket closes at once (OCPP-J 1.6 section 3.2). The core learns it
// from Closed (ADR 0030 section 1).
func TestNoAgreedSubprotocolClosesAndReportsClosed(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	dialed := link.dial(stationPath, nil, "ocpp9.9")
	connect := link.fromGateway(t)
	reply := accepted(connect)
	reply.GetConnectResult().GetAccepted().Subprotocol = ""
	link.toGateway(t, reply)

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	wantCloseStatus(t, result.conn, websocket.StatusProtocolError)
	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusProtocolError))
}

// A station that connects while the core is away gets 503 once the connect
// timeout passes, and tries again later. The core learns from Closed
// (1006) that the socket never opened, in case it answers late. When the
// queue does not work, the answer is 503 at once (ADR 0030 section 3).
func TestRecovery_connectWhileCoreAwayRefuses(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	result := <-dialed
	if result.err == nil ||
		result.response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("dial: %v, want 503", result.err)
	}

	wantClosed(t, link.fromGateway(t), connect, codeAbnormalClosure)

	// A late answer names a socket that is gone, so the relay drops it.
	link.toGateway(t, accepted(connect))

	link.end.down.Store(true)

	result = <-link.dial(stationPath, nil, ocpp16)
	if result.err == nil ||
		result.response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("dial with the queue down: %v, want 503", result.err)
	}
}

// The station keeps its socket while the core restarts (ADR 0030 section
// 3). The frames are the BootNotification example of OCPP-J 1.6 section
// 4.2.1 and its CALLRESULT of section 4.2.2, with a Heartbeat CALL in the
// same form behind it; the relay reads none of them.
//
// The old core takes the CALL and dies before it acknowledges it. While no
// core reads, the station keeps pinging and gets its pongs, and its next
// frame queues behind the first. The socket is still open when the new
// core comes back; it takes both frames in order and its CALLRESULT
// reaches the station on the same socket.
//
// This is the gateway half of M1 done-when 2, at the functional level.
// relay_integration_test.go runs the same case on a Redis server.
// The conformance rig (evcorehq/ocpp-conformance) runs it with the real
// core, by restarting the core service under a connected station.
func TestRecovery_coreRestartKeepsSocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)
	answers := readInBackground(conn)

	writeText(t, conn, bootNotificationCall)
	link.coreDiesBeforeAck(t)

	// The core is away, for longer than one ping of the station.
	for range threePings {
		ping(t, conn)
		time.Sleep(pingGap)
	}

	writeText(t, conn, heartbeatCall)
	ping(t, conn)

	select {
	case answer := <-answers:
		t.Fatalf("station got %q while the core was away", answer)
	default:
	}

	// The new core takes both frames in order and answers.
	link.core = link.broker.Open()
	wantFrame(t, link.fromGateway(t), connect, bootNotificationCall)
	wantFrame(t, link.fromGateway(t), connect, heartbeatCall)
	link.toGateway(t, send(connect, bootNotificationCallResult))

	select {
	case answer := <-answers:
		if answer != bootNotificationCallResult {
			t.Errorf(readMismatch, answer, bootNotificationCallResult)
		}
	case <-time.After(testTimeout):
		t.Fatal("no CALLRESULT on the station's socket")
	}
}

// coreDiesBeforeAck takes the next message as the core and stops before the
// Ack, so the queue gives the message back.
func (link *harness) coreDiesBeforeAck(t *testing.T) {
	t.Helper()

	link.receive(t)

	err := link.core.Close()
	if err != nil {
		t.Fatal(err)
	}
}

// readInBackground reads the station's socket in a goroutine, so the
// station answers pongs, and hands each text message over. A closed socket
// ends the channel.
func readInBackground(conn *websocket.Conn) <-chan string {
	texts := make(chan string, errorBuffer)

	go func() {
		defer close(texts)

		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}

			texts <- string(data)
		}
	}()

	return texts
}

// ping checks that the station's socket answers a ping (RFC 6455 section
// 5.5.2). Something must read the socket meanwhile.
func ping(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	err := conn.Ping(ctx)
	if err != nil {
		t.Fatalf("station ping: %v", err)
	}
}

// When the core stays away past the age limit, the frames wait in the
// queue and the socket closes with 1011 "core unavailable", so the station
// goes offline and works as the spec says (ADR 0030 section 2).
func TestRecovery_coreAwayPastLimitCloses(t *testing.T) {
	t.Parallel()

	link := newHarness(t, func(r *relay.Relay) {
		relay.Shorten(r, shortAge, longAge, manyFrames)
	})
	conn, connect := link.open(t)

	writeText(t, conn, stationFrame)
	wantCloseStatus(t, conn, websocket.StatusInternalError)

	// The core is back: it takes the frame, then Closed.
	wantFrame(t, link.fromGateway(t), connect, stationFrame)
	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusInternalError))
}

// While the queue is down the socket stays open and the frames wait in
// memory. When the queue is back they go out in order (ADR 0030 section
// 2).
func TestRecovery_queueDropKeepsOrder(t *testing.T) {
	t.Parallel()

	link := newHarness(t, func(r *relay.Relay) {
		relay.Shorten(r, longAge, longAge, manyFrames)
	})
	conn, connect := link.open(t)

	link.end.down.Store(true)

	texts := []string{stationFrame1, stationFrame2, stationFrame}
	for _, text := range texts {
		writeText(t, conn, text)
	}

	time.Sleep(coreAway)
	link.end.down.Store(false)

	for _, text := range texts {
		wantFrame(t, link.fromGateway(t), connect, text)
	}

	wantOpen(t, conn)
}

// While the queue is down, the socket closes with 1011 "core unavailable"
// once the oldest waiting frame reaches the age limit or the frames reach
// the size limit. Closed follows the frames when the queue is back (ADR
// 0030 section 2).
func TestRecovery_queueDropPastLimitCloses(t *testing.T) {
	t.Parallel()

	for name, shorten := range map[string]func(*relay.Relay){
		"age": func(r *relay.Relay) {
			relay.Shorten(r, shortAge, longAge, manyFrames)
		},
		"size": func(r *relay.Relay) {
			relay.Shorten(r, longAge, longAge, threeFrames)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queueDropPastLimit(t, shorten)
		})
	}
}

// queueDropPastLimit runs TestRecovery_queueDropPastLimitCloses with the
// limits that shorten sets.
func queueDropPastLimit(t *testing.T, shorten func(*relay.Relay)) {
	t.Helper()

	link := newHarness(t, shorten)
	conn, connect := link.open(t)

	link.end.down.Store(true)

	for range threeFrames {
		writeText(t, conn, stationFrame)
	}

	wantCloseStatus(t, conn, websocket.StatusInternalError)
	link.end.down.Store(false)

	for range threeFrames {
		wantFrame(t, link.fromGateway(t), connect, stationFrame)
	}

	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusInternalError))
}

// A node that cannot beat for the beat limit closes all its sockets with
// 1011: the core has closed its sessions by then (ADR 0030 section 5).
func TestRecovery_beatLossClosesSockets(t *testing.T) {
	t.Parallel()

	link := newHarness(t, func(r *relay.Relay) {
		relay.Shorten(r, longAge, shortBeat, manyFrames)
	})
	conn, _ := link.open(t)

	link.end.down.Store(true)
	wantCloseStatus(t, conn, websocket.StatusInternalError)
}

// A gateway that restarts loses its sockets. The new process beats with
// a new boot id that sorts after every connection id of the old one, so
// the core can drop those sessions, and it reads another destination, so it
// never gets what the core left for the old boot (ADR 0030 sections 3
// and 5). The core side of this case is tested in evcorehq/ocpp.
func TestRecovery_gatewayRestartDropsSessions(t *testing.T) {
	t.Parallel()

	broker := memory.NewBroker()
	first := startRelay(t, broker, nil)
	_, connect := first.open(t)
	oldBoot := first.boot

	// The process dies: no drain, no Closed. A new process starts later.
	first.stop()
	time.Sleep(restartGap)

	// The core still sends to the old boot.
	first.toGateway(t, send(connect, coreFrame))

	second := startRelay(t, broker, nil)
	newBoot := second.bootOfBeat(t)

	if newBoot == oldBoot {
		t.Fatalf("boot id %q did not change", newBoot)
	}

	if connect.GetConnectionId() >= newBoot {
		t.Errorf("connection id %q does not sort before boot id %q",
			connect.GetConnectionId(), newBoot)
	}

	ctx, cancel := context.WithTimeout(t.Context(), coreAway)
	defer cancel()

	delivery, err := second.end.Queue.Receive(
		ctx, gateway.NodeDestination(gatewayID, newBoot),
	)
	if err == nil {
		t.Errorf("new boot got %v, want nothing", delivery.Message())
	}
}

// bootOfBeat returns the boot id of the next heartbeat.
func (link *harness) bootOfBeat(t *testing.T) string {
	t.Helper()

	delivery, input := link.next(t)
	if input.GetNodeHeartbeat().GetGatewayId() != gatewayID {
		t.Fatalf("message = %v, want the heartbeat of %q", input, gatewayID)
	}

	err := delivery.Ack(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	return link.boot
}

// A station whose frames the core handles stays connected, however many it
// sends and however long it stays: only the frames without FrameHandled count
// for the limits (ADR 0030 section 2).
func TestRecovery_handledFramesDoNotCount(t *testing.T) {
	t.Parallel()

	link := newHarness(t, func(r *relay.Relay) {
		relay.Shorten(r, shortAge, longAge, threeFrames)
	})
	conn, connect := link.open(t)

	for number := range uint64(manyHandled) {
		writeText(t, conn, stationFrame)

		msg := link.fromGateway(t)
		wantFrame(t, msg, connect, stationFrame)

		if got := msg.GetFrame().GetNumber(); got != number+firstNumber {
			t.Fatalf("frame number = %d, want %d", got, number+firstNumber)
		}

		time.Sleep(pingGap)
	}

	wantOpen(t, conn)
}

// A Send that the queue delivers twice reaches the station once: the
// relay checks its id (ADR 0030 section 7).
func TestRepeatedSendIsWrittenOnce(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)

	link.end.failAcks.Store(oneFail)
	link.toGateway(t, send(connect, coreFrame1))
	link.toGateway(t, send(connect, coreFrame2))

	for _, want := range []string{coreFrame1, coreFrame2} {
		if got := readText(t, conn); got != want {
			t.Errorf(readMismatch, got, want)
		}
	}
}

// Close of the core closes the socket with its code, and Closed reports
// that code.
func TestCloseOfTheCoreClosesTheSocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)

	link.toGateway(t, &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body: &gateway.CoreMessage_Close{
			Close: &gateway.Close{
				Code:   uint32(websocket.StatusPolicyViolation),
				Reason: "newer connection",
			},
		},
	})

	wantCloseStatus(t, conn, websocket.StatusPolicyViolation)
	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusPolicyViolation))
}

// Drain refuses new stations with 503, closes each socket with 1001 Going
// Away (RFC 6455 section 7.4.1) and publishes Closed (ADR 0030 section
// 8).
func TestDrainClosesEverySocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)

	drained := make(chan error, signalBuffer)

	go func() { drained <- link.relay.Drain(t.Context()) }()

	wantCloseStatus(t, conn, websocket.StatusGoingAway)
	wantClosed(t, link.fromGateway(t), connect,
		uint32(websocket.StatusGoingAway))

	err := <-drained
	if err != nil {
		t.Fatalf("Drain() = %v", err)
	}

	err = link.relay.Drain(t.Context())
	if err != nil {
		t.Errorf("second Drain() = %v", err)
	}

	result := <-link.dial(stationPath, nil, ocpp16)
	if result.err == nil || result.response.StatusCode !=
		http.StatusServiceUnavailable {
		t.Errorf("dial after drain: %v, want 503", result.err)
	}
}

// Drain ends with the error of ctx when a connection does not end in time.
func TestDrainStopsWithItsContext(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	dialed := link.dial(stationPath, nil, ocpp16)
	link.fromGateway(t)

	// The connection ends when its Closed is published. The gate holds that
	// message until Drain has returned, so only ctx can end Drain.
	link.end.gate.Lock()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := link.relay.Drain(ctx)

	link.end.gate.Unlock()

	if !errors.Is(err, context.Canceled) {
		t.Errorf("Drain() = %v, want context.Canceled", err)
	}

	<-dialed
}

// Messages the relay cannot apply are dropped and reported.
func TestBadMessagesOfTheCoreAreReported(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	_, connect := link.open(t)

	link.publish(t, ocppqueue.Message{
		Key:  gateway.StationKey(connect.GetOperatorSlug(), stationID),
		Body: []byte{notProtobuf},
	})

	err := <-link.errs
	if err == nil || !strings.Contains(err.Error(), "decode") {
		t.Errorf("error = %v, want a decode error", err)
	}

	otherStation := send(connect, coreFrame)
	otherStation.StationId = "CP999"
	otherOperator := send(connect, coreFrame)
	otherOperator.OperatorSlug = operatorA

	for _, wrong := range []*gateway.CoreMessage{otherStation, otherOperator} {
		link.toGateway(t, wrong)

		err = <-link.errs
		if !errors.Is(err, relay.ErrStationMismatch) {
			t.Errorf("error = %v, want ErrStationMismatch", err)
		}
	}

	link.toGateway(t, &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    gatewayID,
		Traceparent:  "",
		Body:         nil,
	})

	err = <-link.errs
	if !errors.Is(err, relay.ErrEmptyMessage) {
		t.Errorf("error = %v, want ErrEmptyMessage", err)
	}
}

// A failed Receive is reported and tried again: the link comes back.
func TestReceiveRetriesAfterAFailure(t *testing.T) {
	t.Parallel()

	link := newHarness(t, func(r *relay.Relay) {
		relay.Shorten(r, longAge, longAge, manyFrames)
	})
	conn, connect := link.open(t)

	link.end.down.Store(true)

	err := <-link.errs
	if !errors.Is(err, errQueueDown) {
		t.Errorf("error = %v, want the queue error", err)
	}

	link.end.down.Store(false)
	link.toGateway(t, send(connect, coreFrame))

	if got := readText(t, conn); got != coreFrame {
		t.Errorf(readMismatch, got, coreFrame)
	}
}
