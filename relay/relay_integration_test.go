//go:build !unit && !functional

package relay

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/postgres"
	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/testkit/testdb"
	"google.golang.org/protobuf/proto"
)

// The recovery cases of ADR 0030 on the PostgreSQL queue. The test plays
// the core at the core end of the queue. The real core runs these cases in
// the conformance rig (evcorehq/ocpp-conformance), which restarts the core
// service under a connected station.

const (
	pgTestTimeout    = 10 * time.Second
	pgConnectTimeout = 300 * time.Millisecond
	pgGatewayID      = "gateway-1"
	pgStationID      = "CP001"
	pgStationPath    = "/ocpp/" + pgStationID
	pgOcpp16         = "ocpp1.6"
	pgErrorBuffer    = 64
	pgSignalBuffer   = 1
	pgDefaultLimit   = 0
	// pgCodeAbnormalClosure is the close code when no close frame was
	// exchanged (RFC 6455 section 7.1.5).
	pgCodeAbnormalClosure = 1006
	// pgCoreClass is the first key of the advisory lock that the core end
	// of queue/postgres holds on a station while it works on a message
	// ("qcor").
	pgCoreClass = 0x71636f72
	// pgTwoKeys is the objsubid of a two-key advisory lock in pg_locks.
	pgTwoKeys = 2

	// pgBootNotificationCall and pgBootNotificationCallResult are the examples
	// of OCPP-J 1.6 sections 4.2.1 and 4.2.2. pgHeartbeatCall has the same
	// form.
	pgBootNotificationCall = `[2,"19223201","BootNotification",` +
		`{"chargePointVendor":"VendorX",` +
		`"chargePointModel":"SingleSocketCharger"}]`
	pgBootNotificationCallResult = `[3,"19223201",{"status":"Accepted",` +
		`"currentTime":"2013-02-01T20:53:32.486Z","heartbeatInterval":300}]`
	pgHeartbeatCall = `[2,"19223202","Heartbeat",{}]`
	pgThreePings    = 3
	pgPingGap       = 200 * time.Millisecond
	// pgQueueAway is how long the queue stays down: several retries of the
	// relay, far below the 30 second limit.
	pgQueueAway = 2 * time.Second
	// pgRestartGap is longer than the millisecond of a UUID version 7.
	pgRestartGap    = 5 * time.Millisecond
	pgStationFrame1 = "frame from the station 1"
	pgStationFrame2 = "frame from the station 2"
	pgStationFrame3 = "frame from the station 3"
	pgCoreFrame     = "frame from the core"
	pgNoMessage     = time.Second
)

var errPGQueueDown = errors.New("queue down")

// TestMain starts PostgreSQL 19 and creates the queue's tables, as the
// core's migrations do.
func TestMain(m *testing.M) { os.Exit(testdb.Run(m, pgMigrate)) }

// pgMigrate applies the queue's migrations in version order.
func pgMigrate(ctx context.Context, database *sql.DB) error {
	files, err := fs.ReadDir(postgres.Migrations(), ".")
	if err != nil {
		return fmt.Errorf("read migrations: %w", err)
	}

	for _, file := range files {
		script, err := fs.ReadFile(postgres.Migrations(), file.Name())
		if err != nil {
			return fmt.Errorf("read %s: %w", file.Name(), err)
		}

		_, err = database.ExecContext(ctx, string(script))
		if err != nil {
			return fmt.Errorf("apply %s: %w", file.Name(), err)
		}
	}

	return nil
}

// pgDownEnd is the PostgreSQL gateway end with a switch that takes it down,
// like a lost database. While down, every call fails.
type pgDownEnd struct {
	*postgres.Gateway

	down atomic.Bool
}

func (e *pgDownEnd) Publish(ctx context.Context, msg queue.Message) error {
	if e.down.Load() {
		return errPGQueueDown
	}

	return e.Gateway.Publish(ctx, msg) //nolint:wrapcheck // Test double.
}

//nolint:ireturn // The port hands out a queue.Delivery.
func (e *pgDownEnd) Receive(ctx context.Context) (queue.Delivery, error) {
	if e.down.Load() {
		return nil, errPGQueueDown
	}

	return e.Gateway.Receive(ctx) //nolint:wrapcheck // Test double.
}

func (e *pgDownEnd) Beat(ctx context.Context, boot string) error {
	if e.down.Load() {
		return errPGQueueDown
	}

	return e.Gateway.Beat(ctx, boot) //nolint:wrapcheck // Test double.
}

func (e *pgDownEnd) Backlog(
	ctx context.Context,
	station string,
) (queue.Backlog, error) {
	if e.down.Load() {
		return queue.Backlog{}, errPGQueueDown
	}

	return e.Gateway.Backlog(ctx, station) //nolint:wrapcheck // Test double.
}

// pgHarness is one relay process behind a test HTTP server, on a PostgreSQL
// database. The test plays the core.
type pgHarness struct {
	database *sql.DB
	core     *postgres.Core
	end      *pgDownEnd
	server   *httptest.Server
	stop     func()
}

// pgStartRelay starts a relay for pgGatewayID on database and waits until it
// has beaten.
func pgStartRelay(t *testing.T, database *sql.DB) *pgHarness {
	t.Helper()

	gatewayEnd, err := postgres.NewGateway(database, pgGatewayID)
	if err != nil {
		t.Fatal(err)
	}

	end := &pgDownEnd{Gateway: gatewayEnd, down: atomic.Bool{}}
	gatewayRelay := New(end, pgGatewayID, Options{
		Logger:         nil,
		TracerProvider: nil,
		MeterProvider:  nil,
		StationDomain:  "",
		ConnectTimeout: pgConnectTimeout,
		ReadLimit:      pgDefaultLimit,
	})

	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error, pgSignalBuffer)

	go func() { ran <- gatewayRelay.Run(ctx) }()

	select {
	case <-gatewayRelay.Ready():
	case <-time.After(pgTestTimeout):
		t.Fatal("relay not ready")
	}

	server := httptest.NewServer(gatewayRelay)

	var stopped atomic.Bool

	stop := func() {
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

	t.Cleanup(stop)

	return &pgHarness{
		database: database,
		core:     postgres.NewCore(database),
		end:      end,
		server:   server,
		stop:     stop,
	}
}

// fromGateway returns the next message for the core and acknowledges it.
func (link *pgHarness) fromGateway(t *testing.T) *gateway.GatewayMessage {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), pgTestTimeout)
	defer cancel()

	delivery, err := link.core.Receive(ctx)
	if err != nil {
		t.Fatalf("no message from the gateway: %v", err)
	}

	var msg gateway.GatewayMessage

	err = proto.Unmarshal(delivery.Message().Body, &msg)
	if err != nil {
		t.Fatalf("decode published message: %v", err)
	}

	err = delivery.Ack(ctx)
	if err != nil {
		t.Fatal(err)
	}

	return &msg
}

// toGateway publishes msg as the core, to the relay's node.
func (link *pgHarness) toGateway(t *testing.T, msg *gateway.CoreMessage) {
	t.Helper()

	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}

	err = link.core.Publish(t.Context(), queue.Message{
		StationID: msg.GetStationId(),
		Node:      pgGatewayID,
		Body:      body,
	})
	if err != nil {
		t.Fatal(err)
	}
}

// pgDialResult is the outcome of one station dial.
type pgDialResult struct {
	conn     *websocket.Conn
	response *http.Response
	err      error
}

// dial starts a station connection that offers OCPP 1.6. It completes when
// the core answers.
func (link *pgHarness) dial() <-chan pgDialResult {
	done := make(chan pgDialResult, pgSignalBuffer)
	url := "ws" + strings.TrimPrefix(link.server.URL, "http") + pgStationPath

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), pgTestTimeout)
		defer cancel()

		//nolint:bodyclose // websocket.Dial owns the body.
		conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{
			HTTPClient:           nil,
			HTTPHeader:           nil,
			Host:                 "",
			Subprotocols:         []string{pgOcpp16},
			CompressionMode:      websocket.CompressionDisabled,
			CompressionThreshold: pgDefaultLimit,
			OnPingReceived:       nil,
			OnPongReceived:       nil,
		})
		done <- pgDialResult{conn: conn, response: response, err: err}
	}()

	return done
}

// open connects a station and returns its socket and Connect.
func (link *pgHarness) open(
	t *testing.T,
) (*websocket.Conn, *gateway.GatewayMessage) {
	t.Helper()

	dialed := link.dial()
	connect := link.fromGateway(t)
	link.toGateway(t, pgAccepted(connect))

	result := <-dialed
	if result.err != nil {
		t.Fatalf("dial: %v", result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	return result.conn, connect
}

// pgAccepted is the ConnectResult that completes the upgrade.
func pgAccepted(connect *gateway.GatewayMessage) *gateway.CoreMessage {
	return &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		Traceparent:  "",
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    pgGatewayID,
		Body: &gateway.CoreMessage_ConnectResult{
			ConnectResult: &gateway.ConnectResult{
				Result: &gateway.ConnectResult_Accepted{
					Accepted: &gateway.Accepted{Subprotocol: pgOcpp16},
				},
			},
		},
	}
}

// pgSend is a Send of the core for the connection of connect.
func pgSend(connect *gateway.GatewayMessage, data string) *gateway.CoreMessage {
	return &gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		Traceparent:  "",
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    pgGatewayID,
		Body: &gateway.CoreMessage_Send{
			Send: &gateway.Send{Data: []byte(data)},
		},
	}
}

func pgWriteText(t *testing.T, conn *websocket.Conn, text string) {
	t.Helper()

	err := conn.Write(t.Context(), websocket.MessageText, []byte(text))
	if err != nil {
		t.Fatalf("station write: %v", err)
	}
}

// pgWantFrame checks that msg is a Frame of the connection of connect with
// text.
func pgWantFrame(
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
		t.Errorf("Frame connection id = %q, want %q",
			msg.GetConnectionId(), connect.GetConnectionId())
	}
}

// pgReadInBackground reads the station's socket in a goroutine, so the
// station answers pongs, and hands each text message over.
func pgReadInBackground(conn *websocket.Conn) <-chan string {
	texts := make(chan string, pgErrorBuffer)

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

// pgPing checks that the station's socket answers a pgPing (RFC 6455 section
// 5.5.2). Something must read the socket meanwhile.
func pgPing(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), pgTestTimeout)
	defer cancel()

	err := conn.Ping(ctx)
	if err != nil {
		t.Fatalf("station pgPing: %v", err)
	}
}

// pgWantNoAnswer checks that nothing reached the station.
func pgWantNoAnswer(t *testing.T, answers <-chan string) {
	t.Helper()

	select {
	case answer, open := <-answers:
		if !open {
			t.Fatal("station socket closed while the core was away")
		}

		t.Fatalf("station got %q while the core was away", answer)
	default:
	}
}

// coreCrashes takes the next message as the core, then ends the core's
// session in this test's database as a crash does: PostgreSQL rolls its
// transaction back and frees the station's lock, and the message stays in
// the queue.
func (link *pgHarness) coreCrashes(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), pgTestTimeout)
	defer cancel()

	_, err := link.core.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	var ended int

	err = link.database.QueryRowContext(ctx,
		`SELECT count(pg_terminate_backend(pid)) FROM pg_locks
		WHERE locktype = 'advisory' AND classid = $1 AND objsubid = $2
		AND database = (
			SELECT oid FROM pg_database WHERE datname = current_database()
		)`,
		pgCoreClass, pgTwoKeys,
	).Scan(&ended)
	if err != nil {
		t.Fatal(err)
	}

	if ended != pgSignalBuffer {
		t.Fatalf("ended %d core sessions, want 1", ended)
	}
}

// The station keeps its socket while the core restarts: M1 done-when 2 on
// the PostgreSQL queue (ADR 0030 section 3). The frames are the
// BootNotification example of OCPP-J 1.6 section 4.2.1 and its CALLRESULT
// of section 4.2.2, with a Heartbeat CALL in the same form behind it.
//
// The core takes the CALL and crashes before it acknowledges it: its
// database session ends. While no core reads, the station keeps pinging
// and gets its pongs, and its next frame queues behind the first. The
// socket is still open when a new core starts; it takes both frames in
// order and its CALLRESULT reaches the station on the same socket.
//
// The same case with the real core (evcorehq/ocpp) runs in the conformance
// rig, which restarts the core service under a connected station.
func TestRecovery_coreRestartKeepsSocket(t *testing.T) {
	t.Parallel()

	link := pgStartRelay(t, testdb.Pool(t))
	conn, connect := link.open(t)
	answers := pgReadInBackground(conn)

	pgWriteText(t, conn, pgBootNotificationCall)
	link.coreCrashes(t)

	// The core is away, for longer than one pgPing of the station.
	for range pgThreePings {
		pgPing(t, conn)
		time.Sleep(pgPingGap)
	}

	pgWriteText(t, conn, pgHeartbeatCall)
	pgPing(t, conn)
	pgWantNoAnswer(t, answers)

	// The new core takes both frames in order and answers.
	link.core = postgres.NewCore(link.database)
	pgWantFrame(t, link.fromGateway(t), connect, pgBootNotificationCall)
	pgWantFrame(t, link.fromGateway(t), connect, pgHeartbeatCall)
	link.toGateway(t, pgSend(connect, pgBootNotificationCallResult))

	select {
	case answer := <-answers:
		if answer != pgBootNotificationCallResult {
			t.Errorf("station read %q, want %q",
				answer, pgBootNotificationCallResult)
		}
	case <-time.After(pgTestTimeout):
		t.Fatal("no CALLRESULT on the station's socket")
	}
}

// While the queue is down the socket stays open and the frames wait in
// memory. When the queue is back they go out in order (ADR 0030 section
// 2).
func TestRecovery_queueDropKeepsOrder(t *testing.T) {
	t.Parallel()

	link := pgStartRelay(t, testdb.Pool(t))
	conn, connect := link.open(t)
	answers := pgReadInBackground(conn)

	link.end.down.Store(true)

	texts := []string{pgStationFrame1, pgStationFrame2, pgStationFrame3}
	for _, text := range texts {
		pgWriteText(t, conn, text)
	}

	time.Sleep(pgQueueAway)
	pgPing(t, conn)
	link.end.down.Store(false)

	for _, text := range texts {
		pgWantFrame(t, link.fromGateway(t), connect, text)
	}

	pgPing(t, conn)
	pgWantNoAnswer(t, answers)
}

// A station that connects while the core is away gets 503 once the connect
// timeout passes, and the core learns from Closed (1006) that the socket
// never opened (ADR 0030 section 3).
func TestRecovery_connectWhileCoreAwayRefuses(t *testing.T) {
	t.Parallel()

	link := pgStartRelay(t, testdb.Pool(t))
	dialed := link.dial()

	result := <-dialed
	if result.err == nil ||
		result.response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("dial: %v, want 503", result.err)
	}

	// The core is back: it reads the Connect, then Closed.
	connect := link.fromGateway(t)
	if connect.GetConnect() == nil {
		t.Fatalf("first message = %v, want Connect", connect)
	}

	closed := link.fromGateway(t)
	if closed.GetClosed().GetCode() != pgCodeAbnormalClosure ||
		closed.GetConnectionId() != connect.GetConnectionId() {
		t.Errorf("second message = %v, want Closed 1006 of %q",
			closed, connect.GetConnectionId())
	}
}

// A gateway that restarts loses its sockets. The new process beats with a
// new boot id that sorts after every connection id of the old one, and
// the queue drops what the core left for the old boot (ADR 0030 sections 3
// and 5).
func TestRecovery_gatewayRestartDropsSessions(t *testing.T) {
	t.Parallel()

	database := testdb.Pool(t)
	first := pgStartRelay(t, database)
	_, connect := first.open(t)
	oldBoot := pgBootOf(t, first.core)

	// The process dies: no drain, no Closed. A new process starts later.
	first.stop()
	time.Sleep(pgRestartGap)

	// The core still sends to the old boot.
	first.toGateway(t, pgSend(connect, pgCoreFrame))

	second := pgStartRelay(t, database)
	newBoot := pgBootOf(t, second.core)

	if newBoot == oldBoot {
		t.Fatalf("boot id %q did not change", newBoot)
	}

	if connect.GetConnectionId() >= newBoot {
		t.Errorf("connection id %q does not sort before boot id %q",
			connect.GetConnectionId(), newBoot)
	}

	ctx, cancel := context.WithTimeout(t.Context(), pgNoMessage)
	defer cancel()

	delivery, err := second.end.Gateway.Receive(ctx)
	if err == nil {
		t.Errorf("new boot got %v, want nothing", delivery.Message())
	}
}

// pgBootOf returns the boot id of pgGatewayID as the core sees it.
func pgBootOf(t *testing.T, core *postgres.Core) string {
	t.Helper()

	nodes, err := core.Nodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for _, node := range nodes {
		if node.ID == pgGatewayID {
			return node.Boot
		}
	}

	t.Fatalf("node %q never beat", pgGatewayID)

	return ""
}
