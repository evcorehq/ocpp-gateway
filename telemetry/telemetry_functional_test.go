//go:build !unit && !integration

package telemetry_test

import (
	"bytes"
	"database/sql"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/evcorehq/ocpp-gateway/telemetry"
	_ "github.com/jackc/pgx/v5/stdlib" // The driver of the pool.
)

const (
	tracesPath  = "/otlp/v1/traces"
	metricsPath = "/otlp/v1/metrics"
	logsPath    = "/otlp/v1/logs"
	serviceName = "ocpp-test"
	spanName    = "one message"
	logLine     = "station connected"
	debugLine   = "under the level"
)

// collector is a fake OTLP/HTTP collector. It keeps the requests by path.
type collector struct {
	server  *httptest.Server
	bodies  map[string]string
	headers http.Header
	mu      sync.Mutex
}

func newCollector(t *testing.T) *collector {
	t.Helper()

	fake := &collector{
		server: nil, bodies: map[string]string{}, headers: http.Header{},
		mu: sync.Mutex{},
	}
	fake.server = httptest.NewServer(fake)
	t.Cleanup(fake.server.Close)

	return fake
}

func (c *collector) ServeHTTP(
	writer http.ResponseWriter, request *http.Request,
) {
	body, _ := io.ReadAll(request.Body)

	c.mu.Lock()
	defer c.mu.Unlock()

	c.bodies[request.URL.Path] += string(body)
	maps.Copy(c.headers, request.Header)

	writer.Header().Set("Content-Type", "application/x-protobuf")
	writer.WriteHeader(http.StatusOK)
}

func config(endpoint *url.URL, output io.Writer) telemetry.Config {
	return telemetry.Config{
		Endpoint:  endpoint,
		LogOutput: output,
		Service:   serviceName,
		Version:   "v1.2.3",
		Instance:  "node-1",
		LogLevel:  slog.LevelInfo,
	}
}

func parse(t *testing.T, address string) *url.URL {
	t.Helper()

	endpoint, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}

	return endpoint
}

// outcome is what one program leaves behind.
type outcome struct {
	traceID  string
	localLog string
}

// record runs a program that sends its telemetry to fake: one span with a log
// line, the pool of a database, and a stop.
func record(t *testing.T, fake *collector) outcome {
	t.Helper()

	output := &bytes.Buffer{}

	program, err := telemetry.Start(
		t.Context(), config(parse(t, fake.server.URL+"/otlp"), output),
	)
	if err != nil {
		t.Fatal(err)
	}

	database, err := sql.Open("pgx", "postgres://localhost/none")
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = database.Close() }()

	err = telemetry.ObservePool(program.MeterProvider(), database)
	if err != nil {
		t.Fatal(err)
	}

	ctx, span := program.TracerProvider().Tracer(serviceName).
		Start(t.Context(), spanName)
	program.Logger().InfoContext(ctx, logLine)
	program.Logger().DebugContext(ctx, debugLine)
	span.End()

	err = program.Shutdown(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	return outcome{
		traceID:  span.SpanContext().TraceID().String(),
		localLog: output.String(),
	}
}

// want checks that the requests to path hold every one of texts.
func (c *collector) want(t *testing.T, path string, texts ...string) {
	t.Helper()

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, text := range texts {
		if !strings.Contains(c.bodies[path], text) {
			t.Errorf("%s lacks %q", path, text)
		}
	}
}

// All three signals go to the endpoint, and the OTEL_* variables change
// nothing (ADR 0022 and ADR 0037 of evcorehq/ocpp).
func TestStart_sendsEverySignal(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-from-env=yes")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")

	fake := newCollector(t)
	left := record(t, fake)

	fake.want(t, tracesPath, serviceName, "v1.2.3", "node-1", spanName)
	fake.want(t, metricsPath,
		serviceName, "db.client.connection.count", "go.goroutine.count")
	fake.want(t, logsPath, serviceName, logLine)

	if strings.Contains(fake.bodies[logsPath], debugLine) {
		t.Error("a debug line went to the collector at level info")
	}

	if fake.headers.Get("X-From-Env") != "" {
		t.Error("OTEL_EXPORTER_OTLP_HEADERS set a header")
	}

	if !strings.Contains(left.localLog, left.traceID) {
		t.Errorf("local log has no trace id: %s", left.localLog)
	}
}

// Without a collector the log lines still have a trace id.
//
//nolint:paralleltest // Start sets the error handler of the process.
func TestStart_withoutCollector(t *testing.T) {
	output := &bytes.Buffer{}

	program, err := telemetry.Start(t.Context(), config(nil, output))
	if err != nil {
		t.Fatal(err)
	}

	ctx, span := program.TracerProvider().Tracer(serviceName).
		Start(t.Context(), spanName)
	program.Logger().InfoContext(ctx, logLine)
	span.End()

	if !strings.Contains(output.String(),
		`"trace_id":"`+span.SpanContext().TraceID().String()+`"`) {
		t.Errorf("log = %s, want the trace id", output)
	}

	err = program.Shutdown(t.Context())
	if err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}
}

// A collector that takes the connection and never answers holds up the stop
// for 3 seconds at most.
//
//nolint:paralleltest // Start sets the error handler of the process.
func TestShutdown_silentCollector(t *testing.T) {
	const bound = 4 * time.Second

	var listening net.ListenConfig

	silent, err := listening.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = silent.Close() }()

	program, err := telemetry.Start(t.Context(), config(
		parse(t, "http://"+silent.Addr().String()), io.Discard,
	))
	if err != nil {
		t.Fatal(err)
	}

	_, span := program.TracerProvider().Tracer(serviceName).
		Start(t.Context(), "lost")
	span.End()

	start := time.Now()

	err = program.Shutdown(t.Context())
	if err == nil {
		t.Error("Shutdown() = nil, want the lost data reported")
	}

	if took := time.Since(start); took > bound {
		t.Errorf("Shutdown took %s, want at most 3 seconds", took)
	}
}
