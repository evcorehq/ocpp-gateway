//go:build !unit && !integration

package relay_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	// commandTrace is the example of W3C Trace Context section 3.2.
	commandTrace       = "4bf92f3577b34da6a3ce929d0e0e4736"
	commandTraceparent = "00-" + commandTrace + "-00f067aa0ba902b7-01"
	pollEvery          = 5 * time.Millisecond

	spanConnect = "station connect"
	spanFrame   = "frame from station"
	spanSend    = "frame to station"
	spanClosed  = "station closed"
	spanBeat    = "node heartbeat"

	connectionsMetric = "ocpp.gateway.connections"
	openOne           = connectionsMetric + " ocpp.subprotocol=ocpp1.6=1\n"
	openNone          = connectionsMetric + " ocpp.subprotocol=ocpp1.6=0\n"
)

// recorder keeps the telemetry of one relay in memory.
type recorder struct {
	spans   *tracetest.SpanRecorder
	tracers *sdktrace.TracerProvider
	reader  *sdkmetric.ManualReader
	meters  *sdkmetric.MeterProvider
	logs    *logBuffer
}

func newRecorder() *recorder {
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()

	return &recorder{
		spans:   spans,
		tracers: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)),
		reader:  reader,
		meters:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
		logs:    &logBuffer{data: bytes.Buffer{}, mu: sync.Mutex{}},
	}
}

// logBuffer is a log output that the test reads while the relay writes.
type logBuffer struct {
	data bytes.Buffer
	mu   sync.Mutex
}

func (b *logBuffer) Write(line []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.data.Write(line) //nolint:wrapcheck // Test double.
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.data.String()
}

// errorTap is a log handler that also sends the "error" of each line to errs.
type errorTap struct {
	slog.Handler

	errs chan<- error
}

func (h errorTap) Handle(ctx context.Context, record slog.Record) error {
	record.Attrs(func(attr slog.Attr) bool {
		err, ok := attr.Value.Any().(error)
		if ok {
			select {
			case h.errs <- err:
			default:
			}
		}

		return true
	})

	return h.Handler.Handle(ctx, record) //nolint:wrapcheck // Test double.
}

// logger returns a logger that writes to the recorder and gives each error
// to errs.
func (r *recorder) logger(errs chan<- error) *slog.Logger {
	return slog.New(errorTap{
		Handler: slog.NewJSONHandler(r.logs, &slog.HandlerOptions{
			AddSource: false, Level: slog.LevelDebug, ReplaceAttr: nil,
		}),
		errs: errs,
	})
}

// span waits for the first ended span called name.
//
//nolint:ireturn // The SDK gives an ended span as an interface.
func (r *recorder) span(t *testing.T, name string) sdktrace.ReadOnlySpan {
	t.Helper()

	named := func(span sdktrace.ReadOnlySpan) bool {
		return span.Name() == name
	}

	eventually(t, "span "+name, func() bool {
		return slices.ContainsFunc(r.spans.Ended(), named)
	})

	ended := r.spans.Ended()

	return ended[slices.IndexFunc(ended, named)]
}

// logged waits for a log line that holds every one of parts.
func (r *recorder) logged(t *testing.T, parts ...string) {
	t.Helper()

	holdsAll := func(line string) bool {
		return !slices.ContainsFunc(parts, func(part string) bool {
			return !strings.Contains(line, part)
		})
	}

	eventually(t, "log line with "+strings.Join(parts, " "), func() bool {
		return slices.ContainsFunc(
			slices.Collect(strings.Lines(r.logs.String())), holdsAll,
		)
	})
}

// eventually polls condition until it holds.
func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()

	deadline := time.After(testTimeout)

	for !condition() {
		select {
		case <-deadline:
			t.Fatalf("no %s in time", what)
		case <-time.After(pollEvery):
		}
	}
}

// attributeOf returns the value of key on span, or "".
func attributeOf(span sdktrace.ReadOnlySpan, key attribute.Key) string {
	for _, attr := range span.Attributes() {
		if attr.Key == key {
			return attr.Value.String()
		}
	}

	return ""
}

// traceOf returns the trace id of the traceparent of msg.
func traceOf(t *testing.T, msg *gateway.GatewayMessage) string {
	t.Helper()

	const parts, traceIndex = 4, 1

	fields := strings.Split(msg.GetTraceparent(), "-")
	if len(fields) != parts {
		t.Fatalf("traceparent = %q, want four fields", msg.GetTraceparent())
	}

	return fields[traceIndex]
}

func TestTelemetry_connect(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	// The station is not trusted: its own traceparent is ignored.
	dialed := link.dial(stationPath, http.Header{
		"Traceparent":       {commandTraceparent},
		authorizationHeader: {authorization},
	}, ocpp16)
	connect := link.fromGateway(t)
	link.toGateway(t, accepted(connect))

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	// The span ends with the answer, while the socket stays open.
	span := link.record.span(t, spanConnect)

	if got := traceOf(t, connect); got == commandTrace ||
		got != span.SpanContext().TraceID().String() {
		t.Errorf("trace of Connect = %s, span has %s",
			got, span.SpanContext().TraceID())
	}

	for key, want := range map[attribute.Key]string{
		"ocpp.operator":             "default",
		"ocpp.station_id":           stationID,
		"ocpp.connection_id":        connect.GetConnectionId(),
		"ocpp.gateway_id":           gatewayID,
		"ocpp.subprotocol":          ocpp16,
		"http.response.status_code": "101",
	} {
		if got := attributeOf(span, key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}

	link.record.logged(t, `"level":"INFO"`, `"msg":"station connected"`,
		`"operator":"default","station_id":"CP001"`,
		connect.GetConnectionId(), ocpp16)
}

func TestTelemetry_refused(t *testing.T) {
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
					Refused: &gateway.Refused{
						HttpStatus: http.StatusUnauthorized,
					},
				},
			},
		},
	})

	if (<-dialed).err == nil {
		t.Fatal("the station connected")
	}

	link.record.logged(t, `"level":"WARN"`, `"msg":"station refused"`,
		`"station_id":"CP001"`, `"http_status":401`)

	span := link.record.span(t, spanConnect)
	if got := attributeOf(span, "http.response.status_code"); got != "401" {
		t.Errorf("status = %q, want 401", got)
	}
}

func TestTelemetry_notAStation(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	request, err := http.NewRequestWithContext(
		t.Context(), http.MethodGet, link.server.URL, http.NoBody,
	)
	if err != nil {
		t.Fatal(err)
	}

	response, err := link.server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}

	_ = response.Body.Close()

	link.record.logged(t, `"level":"DEBUG"`, `"http_status":426`)
}

func TestTelemetry_frames(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, connect := link.open(t)

	err := conn.Write(t.Context(), websocket.MessageText, []byte(stationFrame))
	if err != nil {
		t.Fatal(err)
	}

	// A frame has its own trace, not the one of the connection.
	frame := link.fromGateway(t)
	span := link.record.span(t, spanFrame)

	if got := traceOf(t, frame); got == traceOf(t, connect) ||
		got != span.SpanContext().TraceID().String() {
		t.Errorf("trace of Frame = %s, span has %s, Connect has %s",
			got, span.SpanContext().TraceID(), traceOf(t, connect))
	}

	// A message of the core goes on with the trace it carries.
	answer := send(connect, coreFrame)
	answer.Traceparent = commandTraceparent
	link.toGateway(t, answer)

	if got := readText(t, conn); got != coreFrame {
		t.Errorf(readMismatch, got, coreFrame)
	}

	sent := link.record.span(t, spanSend)
	if got := sent.SpanContext().TraceID().String(); got != commandTrace {
		t.Errorf("trace of Send = %s, want %s", got, commandTrace)
	}

	if sent.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("kind of Send = %v, want consumer", sent.SpanKind())
	}
}

func TestTelemetry_closed(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, _ := link.open(t)

	err := conn.Close(websocket.StatusNormalClosure, byeReason)
	if err != nil {
		t.Fatal(err)
	}

	message := link.fromGateway(t)
	span := link.record.span(t, spanClosed)

	want := span.SpanContext().TraceID().String()
	if got := traceOf(t, message); got != want {
		t.Errorf("trace of Closed = %s, span has %s", got, want)
	}

	link.record.logged(t, `"level":"INFO"`, `"msg":"station closed"`,
		`"close_code":1000`, `"close_reason":"bye"`)
}

func TestTelemetry_heartbeat(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	if span := link.record.span(t, spanBeat); span.Parent().IsValid() {
		t.Error("the heartbeat has a parent span")
	}
}

// A message that never reaches a closed socket has a failed span.
func TestTelemetry_sendAfterClose(t *testing.T) {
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
				Code:   uint32(websocket.StatusGoingAway),
				Reason: byeReason,
			},
		},
	})
	link.toGateway(t, send(connect, coreFrame))

	_, _, err := conn.Read(t.Context())
	if err == nil {
		t.Fatal("the station read a frame after Close")
	}

	closing := link.record.span(t, "close station")
	if got := attributeOf(closing, "ocpp.close_code"); got != "1001" {
		t.Errorf("close code = %q, want 1001", got)
	}

	link.fromGateway(t)

	for _, span := range link.record.spans.Ended() {
		if span.Name() == spanSend && span.Status().Code != codes.Error {
			t.Errorf("status of the lost Send = %v, want error", span.Status())
		}
	}
}

// openWithPassword connects a station that sends an Authorization header, and
// moves one frame in each direction.
func (link *harness) openWithPassword(t *testing.T) {
	t.Helper()

	dialed := link.dial(
		stationPath, http.Header{authorizationHeader: {authorization}}, ocpp16,
	)
	connect := link.fromGateway(t)
	link.toGateway(t, accepted(connect))

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	err := result.conn.Write(
		t.Context(), websocket.MessageText, []byte(stationFrame),
	)
	if err != nil {
		t.Fatal(err)
	}

	link.fromGateway(t)
	link.toGateway(t, send(connect, coreFrame))
	readText(t, result.conn)
	link.record.span(t, spanSend)
}

func TestTelemetry_metrics(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	link.openWithPassword(t)

	metrics := link.record.metricText(t)

	for _, name := range []string{
		connectionsMetric,
		"ocpp.gateway.connection.requests",
		"ocpp.gateway.frame.size",
		"from_station",
		"to_station",
	} {
		if !strings.Contains(metrics, name) {
			t.Errorf("metrics lack %q: %s", name, metrics)
		}
	}

	// Each station id would be a new time series (ADR 0037).
	if strings.Contains(metrics, stationID) {
		t.Errorf("a metric names the station: %s", metrics)
	}
}

// Nothing holds a frame or the Authorization header (ADR 0037).
func TestTelemetry_holdsNoSecrets(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	link.openWithPassword(t)

	everything := link.record.metricText(t) + link.record.logs.String() +
		link.record.spanText()

	for _, secret := range []string{authorization, stationFrame, coreFrame} {
		if strings.Contains(everything, secret) {
			t.Errorf("telemetry holds %q", secret)
		}
	}
}

// The count of open connections goes back to zero.
func TestTelemetry_connectionCount(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)
	conn, _ := link.open(t)

	eventually(t, "connection count of 1", func() bool {
		return strings.Contains(link.record.metricText(t), openOne)
	})

	_ = conn.CloseNow()

	eventually(t, "connection count of 0", func() bool {
		return strings.Contains(link.record.metricText(t), openNone)
	})
}

// metricText returns the names, attributes and values of the metrics, one
// line for each series.
func (r *recorder) metricText(t *testing.T) string {
	t.Helper()

	var data metricdata.ResourceMetrics

	err := r.reader.Collect(t.Context(), &data)
	if err != nil {
		t.Fatal(err)
	}

	var text strings.Builder

	for _, scope := range data.ScopeMetrics {
		for _, found := range scope.Metrics {
			for _, line := range series(found.Data) {
				text.WriteString(found.Name + " " + line + "\n")
			}
		}
	}

	return text.String()
}

// series returns the attributes and the value of each series of data.
func series(data metricdata.Aggregation) []string {
	var lines []string

	switch points := data.(type) {
	case metricdata.Sum[int64]:
		for _, point := range points.DataPoints {
			lines = append(lines, fmt.Sprintf(
				"%s=%d", encoded(point.Attributes), point.Value,
			))
		}
	case metricdata.Histogram[int64]:
		for _, point := range points.DataPoints {
			lines = append(lines, fmt.Sprintf(
				"%s=%d", encoded(point.Attributes), point.Count,
			))
		}
	default:
	}

	return lines
}

// encoded returns set as text.
func encoded(set attribute.Set) string {
	return set.Encoded(attribute.DefaultEncoder())
}

// spanText returns the names, statuses and attributes of the ended spans.
func (r *recorder) spanText() string {
	var text strings.Builder

	for _, span := range r.spans.Ended() {
		_, _ = fmt.Fprintln(&text, span.Name(), span.Status().Description,
			encoded(attribute.NewSet(span.Attributes()...)))
	}

	return text.String()
}
