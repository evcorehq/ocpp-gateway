//go:build !unit && !integration

package relay_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	ocppgateway "github.com/evcorehq/ocpp-gateway"
	"github.com/evcorehq/ocpp-gateway/relay"
	"github.com/evcorehq/ocppapi/gateway"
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
	// authorization is a Basic Authorization header (RFC 7617), as a
	// station of security profile 1 sends it.
	authorization = "Basic Q1AwMTpzZWNyZXQ="
	queueBuffer   = 64
	signalBuffer  = 1
	noFailures    = 0
	oneLess       = -1
	oneFailure    = 1
	defaultLimit  = 0
	pollInterval  = 10 * time.Millisecond
	notProtobuf   = 0xff
	byeReason     = "bye"
	dialFailed    = "dial: %v"
	// codeAbnormalClosure is the close code when no close frame was
	// exchanged (RFC 6455 section 7.1.5). It never goes on the wire.
	codeAbnormalClosure = 1006

	// The relay never reads a frame, so the tests move plain text.
	stationFrame = "frame from the station"
	coreFrame    = "frame from the core"
)

var errQueueDown = errors.New("queue down")

// memoryQueue is a queue with one channel per direction. The test plays the
// core: it reads what the relay publishes and answers on the other side.
type memoryQueue struct {
	toCore         chan ocppgateway.Message
	toGateway      chan ocppgateway.Message
	failPublish    atomic.Bool
	failedReceives atomic.Int32
}

func newMemoryQueue() *memoryQueue {
	return &memoryQueue{
		toCore:         make(chan ocppgateway.Message, queueBuffer),
		toGateway:      make(chan ocppgateway.Message, queueBuffer),
		failPublish:    atomic.Bool{},
		failedReceives: atomic.Int32{},
	}
}

func (q *memoryQueue) Publish(
	ctx context.Context,
	msg ocppgateway.Message,
) error {
	if q.failPublish.Load() {
		return errQueueDown
	}

	select {
	case q.toCore <- msg:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("publish: %w", ctx.Err())
	}
}

func (q *memoryQueue) Receive(
	ctx context.Context,
) (ocppgateway.Message, error) {
	if q.failedReceives.Add(oneLess) >= noFailures {
		return ocppgateway.Message{}, errQueueDown
	}

	select {
	case msg := <-q.toGateway:
		return msg, nil
	case <-ctx.Done():
		return ocppgateway.Message{}, fmt.Errorf("receive: %w", ctx.Err())
	}
}

// harness is one relay behind a test HTTP server.
type harness struct {
	queue  *memoryQueue
	relay  *relay.Relay
	server *httptest.Server
	errs   chan error
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	queue := newMemoryQueue()
	errs := make(chan error, queueBuffer)
	gatewayRelay := relay.New(queue, gatewayID, relay.Options{
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
		ConnectTimeout: connectTimeout,
		ReadLimit:      defaultLimit,
	})

	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error, signalBuffer)

	go func() { ran <- gatewayRelay.Run(ctx) }()

	server := httptest.NewServer(gatewayRelay)

	t.Cleanup(func() {
		server.Close()
		cancel()

		err := <-ran
		if err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
	})

	return &harness{
		queue:  queue,
		relay:  gatewayRelay,
		server: server,
		errs:   errs,
	}
}

// fromGateway returns the next message the relay published.
func (link *harness) fromGateway(t *testing.T) *gateway.GatewayMessage {
	t.Helper()

	select {
	case msg := <-link.queue.toCore:
		var decoded gateway.GatewayMessage

		err := proto.Unmarshal(msg.Body, &decoded)
		if err != nil {
			t.Fatalf("decode published message: %v", err)
		}

		if msg.StationID != decoded.GetStationId() {
			t.Fatalf("queue key %q, message station %q",
				msg.StationID, decoded.GetStationId())
		}

		return &decoded
	case <-time.After(testTimeout):
		t.Fatal("no message from the gateway")

		return nil
	}
}

// toGateway publishes msg as the core.
func (link *harness) toGateway(t *testing.T, msg *gateway.CoreMessage) {
	t.Helper()

	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}

	link.queue.toGateway <- ocppgateway.Message{
		StationID: msg.GetStationId(),
		Body:      body,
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
	done := make(chan dialResult, signalBuffer)
	url := "ws" + strings.TrimPrefix(link.server.URL, "http") + path

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()

		//nolint:bodyclose // websocket.Dial owns the body.
		conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{
			HTTPClient:           nil,
			HTTPHeader:           header,
			Host:                 "",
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
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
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
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		Body: &gateway.CoreMessage_Send{
			Send: &gateway.Send{Data: []byte(data)},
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

	if msg.GetConnectionId() != connect.GetConnectionId() {
		t.Error("Frame carries another connection id")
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

// Connect carries the facts of the HTTP request: the gateway node, the
// offered subprotocols in order (OCPP-J 1.6 section 3.1.2) and the
// Authorization header (Security Whitepaper, security profile 1).
func TestConnectCarriesTheRequestFacts(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	dialed := link.dial(
		"/ocpp/CP%2F01",
		http.Header{"Authorization": {authorization}},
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

	if connect.GetGatewayId() != gatewayID {
		t.Errorf("gateway id = %q, want %q", connect.GetGatewayId(), gatewayID)
	}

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

// Frames move unread and in order in both directions, and Closed reports
// the close code of the station (RFC 6455 section 7.4.1).
func TestFramesMoveInBothDirections(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	conn, connect := link.open(t)

	for _, text := range []string{stationFrame + " 1", stationFrame + " 2"} {
		writeText(t, conn, text)
		wantFrame(t, link.fromGateway(t), connect, text)
	}

	link.toGateway(t, send(connect, coreFrame))

	if got := readText(t, conn); got != coreFrame {
		t.Errorf("station read %q, want %q", got, coreFrame)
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

// Each socket gets a new connection id, also for the same station.
func TestEachSocketGetsANewConnectionID(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	_, first := link.open(t)
	_, second := link.open(t)

	if first.GetConnectionId() == second.GetConnectionId() {
		t.Errorf("both sockets have connection id %q",
			first.GetConnectionId())
	}
}

// The core refuses with an HTTP status, for example 404 for an unknown
// station (OCPP-J 1.6 section 3.2).
func TestRefusedUsesTheStatusOfTheCore(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	link.toGateway(t, &gateway.CoreMessage{
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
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
// from Closed.
func TestNoAgreedSubprotocolClosesAndReportsClosed(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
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
// timeout passes, and tries again later. The core learns from Closed that
// the socket never opened, in case it answers late.
func TestRecovery_connectWhileCoreAwayRefuses(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	dialed := link.dial(stationPath, nil, ocpp16)
	connect := link.fromGateway(t)

	result := <-dialed
	if result.err == nil {
		t.Fatal("dial succeeded, want 503")
	}

	if result.response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", result.response.StatusCode)
	}

	wantClosed(t, link.fromGateway(t), connect, codeAbnormalClosure)

	// A late answer names a socket that is gone, so the relay drops it.
	link.toGateway(t, accepted(connect))
}

// The station keeps its socket while the core restarts. The queue holds
// the frames the station sends while no core reads them, and the core
// that comes back answers on the same socket. This is the functional half
// of M1 done-condition 2.
func TestRecovery_coreRestartKeepsSocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	conn, connect := link.open(t)

	// The core is away: nobody reads the queue. The station still sends.
	writeText(t, conn, stationFrame+" while the core is away")

	// The core is back and reads the frame the queue held.
	msg := link.fromGateway(t)
	if got := string(msg.GetFrame().GetData()); got !=
		stationFrame+" while the core is away" {
		t.Errorf("Frame = %q", got)
	}

	link.toGateway(t, send(connect, coreFrame))

	if got := readText(t, conn); got != coreFrame {
		t.Errorf("station read %q, want %q", got, coreFrame)
	}
}

// Close of the core closes the socket with its code, and Closed reports
// that code.
func TestCloseOfTheCoreClosesTheSocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	conn, connect := link.open(t)

	link.toGateway(t, &gateway.CoreMessage{
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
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

// A frame that cannot reach the core closes the socket with 1011, so no
// later frame overtakes it. The station reconnects.
func TestFailedPublishClosesTheSocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	conn, _ := link.open(t)

	link.queue.failPublish.Store(true)
	writeText(t, conn, stationFrame)
	wantCloseStatus(t, conn, websocket.StatusInternalError)
}

// Drain refuses new stations with 503, closes each socket with 1001 Going
// Away (RFC 6455 section 7.4.1) and publishes Closed.
func TestDrainClosesEverySocket(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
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

	link := newHarness(t)

	// The core never answers, so the request stays open past ctx.
	link.queue.failPublish.Store(false)
	dialed := link.dial(stationPath, nil, ocpp16)
	link.fromGateway(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := link.relay.Drain(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Drain() = %v, want context.Canceled", err)
	}

	<-dialed
}

// Messages the relay cannot apply are dropped and reported.
func TestBadMessagesOfTheCoreAreReported(t *testing.T) {
	t.Parallel()

	link := newHarness(t)
	_, connect := link.open(t)

	link.queue.toGateway <- ocppgateway.Message{
		StationID: stationID,
		Body:      []byte{notProtobuf},
	}

	err := <-link.errs
	if err == nil || !strings.Contains(err.Error(), "decode") {
		t.Errorf("error = %v, want a decode error", err)
	}

	wrong := send(connect, coreFrame)
	wrong.StationId = "CP999"
	link.toGateway(t, wrong)

	err = <-link.errs
	if !errors.Is(err, relay.ErrStationMismatch) {
		t.Errorf("error = %v, want ErrStationMismatch", err)
	}

	link.toGateway(t, &gateway.CoreMessage{
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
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

	queue := newMemoryQueue()
	queue.failedReceives.Store(oneFailure)

	var (
		guard sync.Mutex
		errs  []error
	)

	gatewayRelay := relay.New(queue, gatewayID, relay.Options{
		OnError: func(err error) {
			guard.Lock()

			errs = append(errs, err)
			guard.Unlock()
		},
		ConnectTimeout: relay.DefaultConnectTimeout,
		ReadLimit:      defaultLimit,
	})

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	ran := make(chan error, signalBuffer)

	go func() { ran <- gatewayRelay.Run(ctx) }()

	// A message for no connection is dropped, which shows Run asks again.
	queue.toGateway <- ocppgateway.Message{StationID: stationID, Body: nil}

	deadline := time.After(testTimeout)

	for len(queue.toGateway) > noFailures {
		select {
		case <-deadline:
			t.Fatal("Run did not receive again after the failure")
		case <-time.After(pollInterval):
		}
	}

	cancel()

	err := <-ran
	if err != nil {
		t.Errorf("Run() = %v, want nil", err)
	}

	guard.Lock()
	defer guard.Unlock()

	if len(errs) != oneFailure || !errors.Is(errs[noFailures], errQueueDown) {
		t.Errorf("reported %v, want one queue error", errs)
	}
}
