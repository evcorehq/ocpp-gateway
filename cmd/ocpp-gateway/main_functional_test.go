//go:build !unit && !integration

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	ocppgateway "github.com/evcorehq/ocpp-gateway"
	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/memory"
	"github.com/evcorehq/ocpp-gateway/telemetry"
	"github.com/evcorehq/ocppapi/gateway"
	"google.golang.org/protobuf/proto"
)

const (
	testDatabaseURL = "postgres://localhost:5432/ocpp"
	testCertFile    = "../../testdata/cert.pem"
	testKeyFile     = "../../testdata/key.pem"
	loopback        = "127.0.0.1:0"
	startTimeout    = 5 * time.Second
	// queueWait is how long TestRun_WaitsForTheQueue checks that no
	// listener opens.
	queueWait     = 500 * time.Millisecond
	testGatewayID = "gateway-1"
	ocpp16        = "ocpp1.6"
	stationPath   = "/ocpp/CP001"
	stationFrame  = `[2,"19223202","Heartbeat",{}]`
	noCompression = 0
	// codeGoingAway is the close code of the drain (RFC 6455 section
	// 7.4.1).
	codeGoingAway = 1001
)

var errOpen = errors.New("cannot open the queue")

// memoryQueue opens the gateway end of broker, as openPostgres opens the
// PostgreSQL one.
func memoryQueue(broker *memory.Broker) queueOpener {
	return func(
		settings ocppgateway.Settings,
		_ *telemetry.Telemetry,
	) (queue.Gateway, func() error, error) {
		end, err := broker.Gateway(settings.GatewayID)
		if err != nil {
			return nil, nil, err //nolint:wrapcheck // Test double.
		}

		return end, func() error { return nil }, nil
	}
}

// failingQueue is an opener that fails.
//
//nolint:ireturn // The queue port is an interface.
func failingQueue(
	ocppgateway.Settings, *telemetry.Telemetry,
) (queue.Gateway, func() error, error) {
	return nil, nil, errOpen
}

// awayEnd is a gateway end whose Beat always fails, like a database
// without the queue tables.
type awayEnd struct {
	queue.Gateway
}

func (awayEnd) Beat(context.Context, string) error { return errOpen }

// awayQueue opens an end that never beats.
func awayQueue(broker *memory.Broker) queueOpener {
	open := memoryQueue(broker)

	return func(
		settings ocppgateway.Settings,
		record *telemetry.Telemetry,
	) (queue.Gateway, func() error, error) {
		end, closeEnd, err := open(settings, record)

		return awayEnd{Gateway: end}, closeEnd, err
	}
}

// program is one run of the gateway in a goroutine, on a memory broker.
// The test plays the core.
type program struct {
	addr net.Addr
	stop context.CancelFunc
	exit <-chan int
	logs string
	core *memory.Core
}

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

// logFile creates the file that a run writes its logs to. An *os.File may
// be written from the gateway goroutine while the test waits.
func logFile(t *testing.T) *os.File {
	t.Helper()

	file, err := os.Create(filepath.Join(t.TempDir(), "gateway.log"))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = file.Close() })

	return file
}

func readLogs(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(path) //nolint:gosec // A file of t.TempDir.
	if err != nil {
		t.Fatal(err)
	}

	return string(data)
}

// start runs the gateway in a goroutine and waits until it listens.
func start(t *testing.T, values map[string]string) program {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan net.Addr)
	exit := make(chan int)
	logs := logFile(t)
	broker := memory.NewBroker()
	open := memoryQueue(broker)

	go func() { exit <- run(ctx, env(values), logs, ready, open) }()

	select {
	case addr := <-ready:
		return program{
			addr: addr, stop: cancel, exit: exit, logs: logs.Name(),
			core: broker.Core(),
		}
	case code := <-exit:
		cancel()
		t.Fatalf("gateway exited with %d before it listened: %s",
			code, readLogs(t, logs.Name()))
	case <-time.After(startTimeout):
		cancel()
		t.Fatal("gateway did not listen in time")
	}

	return program{
		addr: nil, stop: cancel, exit: exit, logs: logs.Name(), core: nil,
	}
}

// stopAndCheck stops the gateway and checks that it exits cleanly.
func (g program) stopAndCheck(t *testing.T) {
	t.Helper()

	g.stop()

	code := <-g.exit
	logs := readLogs(t, g.logs)

	if code != exitOK {
		t.Errorf("exit code = %d, want %d; logs: %s", code, exitOK, logs)
	}

	if !strings.Contains(logs, `"msg":"gateway stopped"`) {
		t.Errorf("logs do not say the gateway stopped: %s", logs)
	}
}

// fromGateway returns the next message for the core and acknowledges it.
func (g program) fromGateway(t *testing.T) *gateway.GatewayMessage {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), startTimeout)
	defer cancel()

	delivery, err := g.core.Receive(ctx)
	if err != nil {
		t.Fatalf("no message from the gateway: %v", err)
	}

	var msg gateway.GatewayMessage

	err = proto.Unmarshal(delivery.Message().Body, &msg)
	if err != nil {
		t.Fatal(err)
	}

	err = delivery.Ack(ctx)
	if err != nil {
		t.Fatal(err)
	}

	return &msg
}

// accept answers connect with Accepted for OCPP 1.6.
func (g program) accept(t *testing.T, connect *gateway.GatewayMessage) {
	t.Helper()

	body, err := proto.Marshal(&gateway.CoreMessage{
		OperatorSlug: connect.GetOperatorSlug(),
		Traceparent:  "",
		StationId:    connect.GetStationId(),
		ConnectionId: connect.GetConnectionId(),
		GatewayId:    testGatewayID,
		Body: &gateway.CoreMessage_ConnectResult{
			ConnectResult: &gateway.ConnectResult{
				Result: &gateway.ConnectResult_Accepted{
					Accepted: &gateway.Accepted{Subprotocol: ocpp16},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = g.core.Publish(t.Context(), queue.Message{
		StationID: connect.GetStationId(), Node: testGatewayID, Body: body,
	})
	if err != nil {
		t.Fatal(err)
	}
}

// dialed is the outcome of one station dial.
type dialed struct {
	conn *websocket.Conn
	err  error
}

// connectStation opens a station socket to address through client, with
// the core accepting it. It checks that a frame reaches the core.
func (g program) connectStation(
	t *testing.T, client *http.Client, address string,
) (*websocket.Conn, *gateway.GatewayMessage) {
	t.Helper()

	done := make(chan dialed, resultBuffer)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
		defer cancel()

		//nolint:bodyclose // websocket.Dial owns the body.
		conn, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{
			HTTPClient:           client,
			HTTPHeader:           nil,
			Host:                 "",
			Subprotocols:         []string{ocpp16},
			CompressionMode:      websocket.CompressionDisabled,
			CompressionThreshold: noCompression,
			OnPingReceived:       nil,
			OnPongReceived:       nil,
		})
		done <- dialed{conn: conn, err: err}
	}()

	connect := g.fromGateway(t)
	if connect.GetConnect() == nil || connect.GetGatewayId() != testGatewayID {
		t.Fatalf("first message = %v, want Connect from %q",
			connect, testGatewayID)
	}

	g.accept(t, connect)

	result := <-done
	if result.err != nil {
		t.Fatalf("dial %s: %v", address, result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	err := result.conn.Write(
		t.Context(), websocket.MessageText, []byte(stationFrame),
	)
	if err != nil {
		t.Fatal(err)
	}

	frame := g.fromGateway(t)
	if string(frame.GetFrame().GetData()) != stationFrame {
		t.Errorf("message = %v, want Frame %q", frame, stationFrame)
	}

	return result.conn, connect
}

// stopAndDrain stops the gateway with the station connected: the socket
// gets 1001 Going Away and the core gets Closed (ADR 0030 section 8).
func (g program) stopAndDrain(
	t *testing.T, conn *websocket.Conn, connect *gateway.GatewayMessage,
) {
	t.Helper()

	g.stopAndCheck(t)

	ctx, cancel := context.WithTimeout(t.Context(), startTimeout)
	defer cancel()

	_, _, err := conn.Read(ctx)
	if websocket.CloseStatus(err) != codeGoingAway {
		t.Errorf("station read after stop: %v, want close 1001", err)
	}

	closed := g.fromGateway(t)
	if closed.GetClosed().GetCode() != codeGoingAway ||
		closed.GetConnectionId() != connect.GetConnectionId() {
		t.Errorf("last message = %v, want Closed 1001", closed)
	}
}

func TestRun_PlainListener(t *testing.T) {
	t.Parallel()

	running := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
	})

	conn, connect := running.connectStation(t, http.DefaultClient,
		"ws://"+running.addr.String()+stationPath)
	running.stopAndDrain(t, conn, connect)
}

// The traces, metrics and logs of a station go to the collector before the
// program ends, and they hold no frame.
func TestRun_Telemetry(t *testing.T) {
	t.Parallel()

	var (
		received strings.Builder
		mutex    sync.Mutex
	)

	collector := httptest.NewServer(http.HandlerFunc(func(
		_ http.ResponseWriter, request *http.Request,
	) {
		body, _ := io.ReadAll(request.Body)

		mutex.Lock()
		defer mutex.Unlock()

		_, _ = received.Write(body)
	}))
	defer collector.Close()

	running := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvGatewayID:            testGatewayID,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvTelemetryEndpoint:    collector.URL,
	})
	conn, connect := running.connectStation(t, http.DefaultClient,
		"ws://"+running.addr.String()+stationPath)
	running.stopAndDrain(t, conn, connect)

	mutex.Lock()
	defer mutex.Unlock()

	for _, want := range []string{
		serviceName, "station connect", "frame from station",
		"station closed", "ocpp.gateway.connections",
	} {
		if !strings.Contains(received.String(), want) {
			t.Errorf("the collector did not receive %q", want)
		}
	}

	if strings.Contains(received.String(), stationFrame) {
		t.Error("the collector received a frame")
	}
}

func TestRun_TLSListener(t *testing.T) {
	t.Parallel()

	running := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
		ocppgateway.EnvStationCAFile:        testCertFile,
	})

	conn, connect := running.connectStation(t, tlsClient(t),
		"wss://"+running.addr.String()+stationPath)
	running.stopAndDrain(t, conn, connect)
}

// The listener speaks TLS 1.2 with the four suites that every station side
// knows, and no older version (OCPP 1.6 Security Whitepaper, A00.FR.312 and
// A00.FR.317).
func TestRun_TLSVersionsAndSuites(t *testing.T) {
	t.Parallel()

	running := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
	})

	for _, suite := range []uint16{
		tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_RSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
	} {
		err := running.handshake(t, tls.VersionTLS12, suite)
		if err != nil {
			t.Errorf("%s: %v", tls.CipherSuiteName(suite), err)
		}
	}

	err := running.handshake(
		t, tls.VersionTLS11, tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA,
	)
	if err == nil {
		t.Error("TLS 1.1: no error")
	}

	running.stopAndCheck(t)
}

// handshake makes a TLS connection with one version and one cipher suite.
func (g program) handshake(t *testing.T, version, suite uint16) error {
	t.Helper()

	config := tlsClientConfig(t)
	config.MinVersion = version
	config.MaxVersion = version
	config.CipherSuites = []uint16{suite}

	//nolint:exhaustruct_v5 // The other fields keep the crypto/tls defaults.
	conn, err := (&tls.Dialer{Config: config}).DialContext(
		t.Context(), "tcp", g.addr.String(),
	)
	if err != nil {
		return err //nolint:wrapcheck // the test prints it
	}

	return conn.Close() //nolint:wrapcheck // the test prints it
}

// A gateway that cannot beat never opens its listener, and still stops
// cleanly.
func TestRun_WaitsForTheQueue(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan net.Addr, resultBuffer)
	exit := make(chan int)
	logs := logFile(t)
	values := map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
	}

	go func() {
		exit <- run(ctx, env(values), logs, ready,
			awayQueue(memory.NewBroker()))
	}()

	time.Sleep(queueWait)

	select {
	case addr := <-ready:
		t.Errorf("gateway listens on %v without the queue", addr)
	default:
	}

	cancel()

	code := <-exit
	if code != exitOK {
		t.Errorf("exit code = %d, want %d", code, exitOK)
	}

	if !strings.Contains(readLogs(t, logs.Name()), "cannot open the queue") {
		t.Error("logs do not report the failed beat")
	}
}

// tlsClientConfig returns the TLS side of a client that trusts the test
// certificates.
func tlsClientConfig(t *testing.T) *tls.Config {
	t.Helper()

	pemBytes, err := os.ReadFile(testCertFile)
	if err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pemBytes)

	//nolint:exhaustruct_v5 // The other fields keep the crypto/tls defaults.
	return &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	}
}

// tlsClient returns an HTTP client that trusts the test certificates.
func tlsClient(t *testing.T) *http.Client {
	t.Helper()

	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		t.Fatal("http.DefaultTransport is not an *http.Transport")
	}

	transport = transport.Clone()
	transport.TLSClientConfig = tlsClientConfig(t)

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	return &http.Client{Transport: transport}
}

// failCase is one run of the gateway that must fail.
type failCase struct {
	name   string
	values map[string]string
	open   queueOpener
	code   int
	log    string
}

// failCases are the runs of TestRun_Fails.
func failCases(missing string) []failCase {
	return []failCase{
		{
			name:   "invalid settings",
			values: map[string]string{},
			open:   failingQueue,
			code:   exitSettings,
			log:    "OCPP_DATABASE_URL: is required",
		},
		{
			name: "queue URL not supported yet",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvQueueURL:    "nats://localhost:4222",
			},
			open: failingQueue,
			code: exitSettings,
			log:  "OCPP_QUEUE_URL: scheme nats is not supported yet",
		},
		{
			name: "queue does not open",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
			},
			open: failingQueue,
			code: exitFailure,
			log:  "cannot open the queue",
		},
		{
			name: "certificate file missing",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvTLSCertFile: missing,
				ocppgateway.EnvTLSKeyFile:  missing,
			},
			open: memoryQueue(memory.NewBroker()),
			code: exitFailure,
			log:  "station TLS: load gateway certificate",
		},
		{
			name: "listen address invalid",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL:          testDatabaseURL,
				ocppgateway.EnvStationListenAddress: "127.0.0.1:-1",
			},
			open: memoryQueue(memory.NewBroker()),
			code: exitFailure,
			log:  "listen for stations",
		},
	}
}

func TestRun_Fails(t *testing.T) {
	t.Parallel()

	tests := failCases(filepath.Join(t.TempDir(), "missing.pem"))

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			logs := logFile(t)
			code := run(t.Context(), env(test.values), logs, nil, test.open)
			checkFailure(t, code, test.code, readLogs(t, logs.Name()), test.log)
		})
	}
}

func checkFailure(t *testing.T, code, wantCode int, logs, wantLog string) {
	t.Helper()

	if code != wantCode {
		t.Errorf("exit code = %d, want %d", code, wantCode)
	}

	if !strings.Contains(logs, wantLog) {
		t.Errorf("logs %q do not contain %q", logs, wantLog)
	}
}

// errFake is the error that fakeServer returns.
var errFake = errors.New("fake failure")

// fakeServer is a stationServer whose Serve and Shutdown results the test
// sets.
type fakeServer struct {
	serveErr    error
	shutdownErr error
	stopped     chan struct{}
}

// Serve returns serveErr at once, or after Shutdown when stopped is set.
func (f *fakeServer) Serve(net.Listener) error {
	if f.stopped != nil {
		<-f.stopped
	}

	return f.serveErr
}

// Shutdown ends Serve and returns shutdownErr.
func (f *fakeServer) Shutdown(context.Context) error {
	if f.stopped != nil && f.shutdownErr == nil {
		close(f.stopped)
	}

	return f.shutdownErr
}

// fakeDrainer is a drainer that returns err.
type fakeDrainer struct {
	err error
}

func (f fakeDrainer) Drain(context.Context) error { return f.err }

// postgresSettings are settings for openPostgres with databaseURL.
func postgresSettings(
	t *testing.T, databaseURL, gatewayID string,
) ocppgateway.Settings {
	t.Helper()

	parsed, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}

	return ocppgateway.Settings{
		DatabaseURL:          parsed,
		QueueURL:             nil,
		TelemetryEndpoint:    nil,
		GatewayID:            gatewayID,
		StationListenAddress: loopback,
		TLSCertFile:          "",
		TLSKeyFile:           "",
		TLSCertDir:           "",
		StationDomain:        "",
		StationCAFile:        "",
		LogLevel:             slog.LevelInfo,
	}
}

// noTelemetry is the telemetry of a program without a collector.
func noTelemetry(t *testing.T) *telemetry.Telemetry {
	t.Helper()

	record, err := telemetry.Start(t.Context(), telemetry.Config{
		Endpoint:  nil,
		LogOutput: io.Discard,
		Service:   serviceName,
		Version:   version(),
		Instance:  testGatewayID,
		LogLevel:  slog.LevelInfo,
	})
	if err != nil {
		t.Fatal(err)
	}

	return record
}

// openPostgres opens no connection before the first call, so it works
// without a database.
func TestOpenPostgres(t *testing.T) {
	t.Parallel()

	end, closeEnd, err := openPostgres(
		postgresSettings(t, testDatabaseURL, testGatewayID),
		noTelemetry(t),
	)
	if err != nil || end == nil {
		t.Fatalf("openPostgres = %v, %v, want an end", end, err)
	}

	err = closeEnd()
	if err != nil {
		t.Errorf("close: %v", err)
	}
}

// pgx checks the database URL.
func TestOpenPostgres_BadURL(t *testing.T) {
	t.Parallel()

	_, _, err := openPostgres(
		postgresSettings(t, testDatabaseURL+"?sslmode=bogus", testGatewayID),
		noTelemetry(t),
	)
	if err == nil || !strings.Contains(err.Error(), "database URL") {
		t.Errorf("openPostgres = %v, want a database URL error", err)
	}
}

// The queue needs a gateway id.
func TestOpenPostgres_NoGatewayID(t *testing.T) {
	t.Parallel()

	_, _, err := openPostgres(
		postgresSettings(t, testDatabaseURL, ""), noTelemetry(t),
	)
	if err == nil {
		t.Error("openPostgres = nil, want an error")
	}
}

func TestRunServer_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		server *fakeServer
		drain  error
		want   string
	}{
		{
			name: "serve fails before stop",
			server: &fakeServer{
				serveErr: errFake, shutdownErr: nil, stopped: nil,
			},
			drain: nil,
			want:  "serve stations: fake failure",
		},
		{
			name: "shutdown fails",
			server: &fakeServer{
				serveErr:    nil,
				shutdownErr: errFake,
				stopped:     make(chan struct{}),
			},
			drain: nil,
			want:  "stop station listener: fake failure",
		},
		{
			name: "drain fails",
			server: &fakeServer{
				serveErr:    nil,
				shutdownErr: nil,
				stopped:     make(chan struct{}),
			},
			drain: errFake,
			want:  "drain stations: fake failure",
		},
		{
			name: "serve ends with another error on stop",
			server: &fakeServer{
				serveErr:    errFake,
				shutdownErr: nil,
				stopped:     make(chan struct{}),
			},
			drain: nil,
			want:  "serve stations: fake failure",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := runServerStopped(t, test.server, test.drain)
			if err == nil || err.Error() != test.want {
				t.Errorf("runServer = %v, want %q", err, test.want)
			}
		})
	}
}

// runServerStopped runs runServer on server with a context that is already
// cancelled, so a server that does not fail at once is stopped.
func runServerStopped(t *testing.T, server *fakeServer, drain error) error {
	t.Helper()

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(t.Context(), "tcp", loopback)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	if server.stopped != nil {
		cancel()
		t.Cleanup(func() { releaseServe(server.stopped) })
	}

	defer cancel()

	return runServer(ctx, server, fakeDrainer{err: drain}, listener, nil)
}

// releaseServe ends a fake Serve that a failed Shutdown left blocked.
func releaseServe(stopped chan struct{}) {
	select {
	case <-stopped:
	default:
		close(stopped)
	}
}
