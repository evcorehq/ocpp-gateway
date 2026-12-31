//go:build !unit && !integration

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
	"google.golang.org/protobuf/proto"
)

const (
	// longHeader is more than maxHeaderBytes and the 4 KiB that net/http adds.
	longHeader   = 2 * maxHeaderBytes
	testQueueURL = "redis://localhost:6379/0"
	testCertFile = "../../testdata/cert.pem"
	testCRLFile  = "../../testdata/crl.pem"
	testKeyFile  = "../../testdata/key.pem"
	network      = "tcp"
	loopback     = "127.0.0.1:0"
	startTimeout = 5 * time.Second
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

// memoryQueue opens a queue on broker, as driver.Open opens one on a server.
func memoryQueue(broker *memory.Broker) queueOpener {
	return func(_ context.Context, address string) (ocppqueue.Queue, error) {
		if address != testQueueURL {
			return nil, errOpen
		}

		return broker.Open(), nil
	}
}

// failingQueue is an opener that fails.
//
//nolint:ireturn // The queue port is an interface.
func failingQueue(context.Context, string) (ocppqueue.Queue, error) {
	return nil, errOpen
}

// awayQueue is a queue whose Publish always fails, like a server that is away.
type awayQueue struct {
	ocppqueue.Queue
}

func (awayQueue) Publish(context.Context, string, ocppqueue.Message) error {
	return errOpen
}

// openAway opens a queue that never takes a heartbeat.
//
//nolint:ireturn // The queue port is an interface.
func openAway(context.Context, string) (ocppqueue.Queue, error) {
	return awayQueue{Queue: memory.NewBroker().Open()}, nil
}

// program is one run of the gateway in a goroutine, on a memory broker.
// The test plays the core.
type program struct {
	addr net.Addr
	stop context.CancelFunc
	exit <-chan int
	logs string
	core *memory.Queue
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
			core: broker.Open(),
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

// fromGateway returns the next message about a station and acknowledges it. It
// skips the heartbeats.
func (g program) fromGateway(t *testing.T) *gateway.GatewayMessage {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), startTimeout)
	defer cancel()

	for {
		delivery, err := g.core.Receive(ctx, gateway.CoreDestination)
		if err != nil {
			t.Fatalf("no message from the gateway: %v", err)
		}

		var input gateway.CoreInput

		err = errors.Join(
			proto.Unmarshal(delivery.Message().Body, &input),
			delivery.Ack(ctx),
		)
		if err != nil {
			t.Fatal(err)
		}

		if msg := input.GetGatewayMessage(); msg != nil {
			return msg
		}
	}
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

	err = g.core.Publish(
		t.Context(),
		gateway.NodeDestination(connect.GetGatewayId(), connect.GetBootId()),
		ocppqueue.Message{
			Key: gateway.StationKey(
				connect.GetOperatorSlug(), connect.GetStationId(),
			),
			Body: body,
		},
	)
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
		ocppgateway.EnvQueueURL:             testQueueURL,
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
		ocppgateway.EnvQueueURL:             testQueueURL,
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
		ocppgateway.EnvQueueURL:             testQueueURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
		ocppgateway.EnvStationCAFile:        testCertFile,
		ocppgateway.EnvStationCRLFile:       testCRLFile,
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
		ocppgateway.EnvQueueURL:             testQueueURL,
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
		t.Context(), network, g.addr.String(),
	)
	if err != nil {
		return err //nolint:wrapcheck // the test prints it
	}

	return conn.Close() //nolint:wrapcheck // the test prints it
}

// A connection that stays silent after an HTTP answer is closed. The client
// needs no password to open one.
func TestRun_ClosesAnIdleConnection(t *testing.T) {
	t.Parallel()

	running := start(t, map[string]string{
		ocppgateway.EnvQueueURL:             testQueueURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
	})

	conn, err := new(net.Dialer).DialContext(
		t.Context(), network, running.addr.String(),
	)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = conn.Close() }()

	err = conn.SetDeadline(time.Now().Add(idleTimeout + readHeaderTimeout))
	if err != nil {
		t.Fatal(err)
	}

	_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: csms\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}

	// ReadAll ends when the gateway closes the connection.
	answer, err := io.ReadAll(conn)
	if err != nil || !strings.Contains(string(answer), "426") {
		t.Errorf("answer %q and error %v, want 426 and a close", answer, err)
	}

	running.stopAndCheck(t)
}

// The gateway refuses a handshake whose headers are far longer than a password
// can be. Nothing of it goes on the queue.
func TestRun_RefusesLongHeaders(t *testing.T) {
	t.Parallel()

	running := start(t, map[string]string{
		ocppgateway.EnvQueueURL:             testQueueURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
	})

	request, err := http.NewRequestWithContext(
		t.Context(), http.MethodGet, "http://"+running.addr.String()+"/CP1",
		http.NoBody,
	)
	if err != nil {
		t.Fatal(err)
	}

	request.Header.Set(
		"Authorization", "Basic "+strings.Repeat("A", longHeader),
	)

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("status %d, want 431", response.StatusCode)
	}

	running.stopAndCheck(t)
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
		ocppgateway.EnvQueueURL:             testQueueURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvGatewayID:            testGatewayID,
	}

	go func() {
		exit <- run(ctx, env(values), logs, ready,
			openAway)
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
			log:    "OCPP_QUEUE_URL: is required",
		},
		{
			name: "queue does not open",
			values: map[string]string{
				ocppgateway.EnvQueueURL: testQueueURL,
			},
			open: failingQueue,
			code: exitFailure,
			log:  "cannot open the queue",
		},
		{
			name: "certificate file missing",
			values: map[string]string{
				ocppgateway.EnvQueueURL:    testQueueURL,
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
				ocppgateway.EnvQueueURL:             testQueueURL,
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

	listener, err := listenConfig.Listen(t.Context(), network, loopback)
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
