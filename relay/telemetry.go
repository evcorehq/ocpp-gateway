package relay

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/evcorehq/ocpp-gateway/traceparent"
	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// scope names this package as the source of its spans and metrics.
const scope = "github.com/evcorehq/ocpp-gateway/relay"

// The names of the spans (ADR 0037 of evcorehq/ocpp).
const (
	spanConnect = "station connect"
	spanFrame   = "frame from station"
	spanSend    = "frame to station"
	spanClose   = "close station"
	spanClosed  = "station closed"
	spanBeat    = "node heartbeat"
)

// The attributes of the spans and metrics.
const (
	operatorKey    attribute.Key = "ocpp.operator"
	stationKey     attribute.Key = "ocpp.station_id"
	connectionKey  attribute.Key = "ocpp.connection_id"
	gatewayKey     attribute.Key = "ocpp.gateway_id"
	subprotocolKey attribute.Key = "ocpp.subprotocol"
	closeCodeKey   attribute.Key = "ocpp.close_code"
	sizeKey        attribute.Key = "ocpp.frame.size"
	directionKey   attribute.Key = "ocpp.direction"
	statusKey      attribute.Key = "http.response.status_code"

	fromStation = "from_station"
	toStation   = "to_station"
)

// The log keys.
const (
	logOperator    = "operator"
	logStation     = "station_id"
	logConnection  = "connection_id"
	logGateway     = "gateway_id"
	logSubprotocol = "subprotocol"
	logStatus      = "http_status"
	logCloseCode   = "close_code"
	logCloseReason = "close_reason"
	logError       = "error"
)

// The bucket bounds of the frame size, in bytes: from 64 bytes to the read
// limit of 1 MiB, each one four times the last.
const (
	smallestBucket = 64
	largestBucket  = 1 << 20
	bucketFactor   = 4
)

// sizeBuckets returns the bucket bounds of the frame size.
func sizeBuckets() []float64 {
	var bounds []float64

	for bound := smallestBucket; bound <= largestBucket; bound *= bucketFactor {
		bounds = append(bounds, float64(bound))
	}

	return bounds
}

// instruments record what the relay does.
type instruments struct {
	tracer      trace.Tracer
	logger      *slog.Logger
	connections metric.Int64UpDownCounter
	requests    metric.Int64Counter
	frames      metric.Int64Histogram
}

// newInstruments returns the instruments of options. A nil logger or provider
// records nothing.
func newInstruments(options Options) *instruments {
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	tracers := options.TracerProvider
	if tracers == nil {
		tracers = tracenoop.NewTracerProvider()
	}

	meters := options.MeterProvider
	if meters == nil {
		meters = metricnoop.NewMeterProvider()
	}

	meter := meters.Meter(scope)

	// Only a bad name or unit gives an error, and these are fixed.
	connections, _ := meter.Int64UpDownCounter(
		"ocpp.gateway.connections",
		metric.WithUnit("{connection}"),
		metric.WithDescription("Open station connections."),
	)
	requests, _ := meter.Int64Counter(
		"ocpp.gateway.connection.requests",
		metric.WithUnit("{request}"),
		metric.WithDescription("Connection requests, by HTTP status."),
	)
	frames, _ := meter.Int64Histogram(
		"ocpp.gateway.frame.size",
		metric.WithUnit("By"),
		metric.WithDescription("Size of the frames, by direction."),
		metric.WithExplicitBucketBoundaries(sizeBuckets()...),
	)

	return &instruments{
		tracer:      tracers.Tracer(scope),
		logger:      logger,
		connections: connections,
		requests:    requests,
		frames:      frames,
	}
}

// frame counts one frame of size bytes.
func (i *instruments) frame(ctx context.Context, direction string, size int) {
	i.frames.Record(ctx, int64(size),
		metric.WithAttributes(directionKey.String(direction)))
}

// opened counts one more open connection of subprotocol, or one less when
// change is negative.
func (i *instruments) opened(
	ctx context.Context, subprotocol string, change int64,
) {
	i.connections.Add(ctx, change,
		metric.WithAttributes(subprotocolKey.String(subprotocol)))
}

// start starts a new trace for a message of conn to the core.
//
//nolint:ireturn,spancheck // The publisher of conn ends the span.
func (i *instruments) start(
	ctx context.Context,
	conn *connection,
	name string,
	attributes ...attribute.KeyValue,
) (context.Context, trace.Span) {
	return i.tracer.Start(ctx, name,
		trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(conn.attributes()...),
		trace.WithAttributes(attributes...),
	)
}

// resume starts the span of a message of the core for the socket of conn, in
// the trace of that message.
//
//nolint:ireturn,spancheck // The writer of conn ends the span.
func (i *instruments) resume(
	ctx context.Context,
	conn *connection,
	msg *gateway.CoreMessage,
) trace.Span {
	name := spanSend
	if msg.GetClose() != nil {
		name = spanClose
	}

	_, span := i.tracer.Start(
		traceparent.NewContext(ctx, msg.GetTraceparent()), name,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(conn.attributes()...),
	)

	return span
}

// fail marks span as failed. The reason is a fixed text or the text of an
// error of this side: never what a station sent.
func fail(span trace.Span, reason string) {
	span.SetStatus(codes.Error, reason)
}

// attributes names conn on a span.
func (c *connection) attributes() []attribute.KeyValue {
	return []attribute.KeyValue{
		operatorKey.String(c.operator),
		stationKey.String(c.station),
		connectionKey.String(c.id),
		gatewayKey.String(c.gatewayID),
	}
}

// logAttrs names conn on a log line.
func (c *connection) logAttrs() []any {
	return []any{
		slog.String(logOperator, c.operator),
		slog.String(logStation, c.station),
		slog.String(logConnection, c.id),
		slog.String(logGateway, c.gatewayID),
	}
}

// upgrade is the answer to one connection request. It records the request
// once, when the HTTP status is known: a WebSocket then stays open for
// weeks, and its span must not.
type upgrade struct {
	http.ResponseWriter

	record func(status int)
	once   sync.Once
}

// WriteHeader implements [http.ResponseWriter].
func (u *upgrade) WriteHeader(status int) {
	u.answered(status)
	u.ResponseWriter.WriteHeader(status)
}

// Unwrap lets the WebSocket library take over the connection.
func (u *upgrade) Unwrap() http.ResponseWriter { return u.ResponseWriter }

// answered records status, once.
func (u *upgrade) answered(status int) {
	u.once.Do(func() { u.record(status) })
}

// observe returns ctx and writer with the span of the connection request.
// The span ends with the HTTP answer. A traceparent header of the station is
// ignored: a station is not trusted.
func (r *Relay) observe(
	ctx context.Context,
	writer http.ResponseWriter,
	held *slot,
) (context.Context, *upgrade) {
	//nolint:spancheck // The answer to the request ends the span.
	ctx, span := r.instruments.tracer.Start(
		ctx, spanConnect,
		trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(gatewayKey.String(r.gatewayID)),
	)

	//nolint:spancheck // The answer to the request ends the span.
	return ctx, &upgrade{
		ResponseWriter: writer,
		record: func(status int) {
			r.answered(ctx, span, held, status)
		},
		once: sync.Once{},
	}
}

// answered records the answer to one connection request: status on the span,
// which ends, the count, and one log line.
func (r *Relay) answered(
	ctx context.Context, span trace.Span, held *slot, status int,
) {
	defer span.End()

	span.SetAttributes(statusKey.Int(status))
	r.instruments.requests.Add(ctx, one,
		metric.WithAttributes(statusKey.Int(status)))

	if status >= http.StatusInternalServerError {
		fail(span, http.StatusText(status))
	}

	logger := r.instruments.logger
	if held.asked == nil {
		// No station asked: a health check, or a wrong URL.
		logger.DebugContext(ctx, "connection request refused",
			logGateway, r.gatewayID, logStatus, status)

		return
	}

	span.SetAttributes(held.asked.attributes()...)
	logger = logger.With(held.asked.logAttrs()...)

	if status != http.StatusSwitchingProtocols {
		logger.WarnContext(ctx, "station refused", logStatus, status)

		return
	}

	subprotocol := held.asked.agreed()
	span.SetAttributes(subprotocolKey.String(subprotocol))
	logger.InfoContext(ctx, "station connected", logSubprotocol, subprotocol)
}
