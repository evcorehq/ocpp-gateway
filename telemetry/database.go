package telemetry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// scope names this package as the source of its spans and metrics.
const scope = "github.com/evcorehq/ocpp-gateway/telemetry"

// queryNamePrefix starts the comment that names a query. sqlc writes it.
const queryNamePrefix = "-- name:"

// The attributes of a query (OpenTelemetry semantic conventions for database
// client calls).
const (
	systemKey    attribute.Key = "db.system.name"
	queryKey     attribute.Key = "db.query.summary"
	sqlStateKey  attribute.Key = "db.response.status_code"
	errorTypeKey attribute.Key = "error.type"
	stateKey     attribute.Key = "db.client.connection.state"

	postgresql = "postgresql"
)

// durationBuckets returns the bucket bounds, in seconds, that the semantic
// conventions advise for the duration of a query.
//
//nolint:revive // The numbers are the list of the conventions.
func durationBuckets() []float64 {
	return []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}
}

// queryStartKey is the context key of the start of a query.
type queryStartKey struct{}

// queryStart is what the start of a query leaves for its end.
type queryStart struct {
	at   time.Time
	span trace.Span
	name string
}

// queryTracer records each query of pgx.
type queryTracer struct {
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

// NewQueryTracer returns the tracer to set on the pgx connection config. It
// measures every query, and gives a span to each one that runs inside a trace.
// A query outside a trace, such as one that polls the queue, gets no span: it
// runs all the time.
//
// The name of a query comes from its first line, "-- name: AddEvent :exec", as
// sqlc writes it. A query without one gets its SQL command, such as "SELECT".
// The arguments are never recorded. A failed query shows its SQLSTATE and not
// its message, which can quote a value.
//
//nolint:ireturn // pgx takes the interface.
func NewQueryTracer(
	tracers trace.TracerProvider,
	meters metric.MeterProvider,
) (pgx.QueryTracer, error) {
	duration, err := meters.Meter(scope).Float64Histogram(
		"db.client.operation.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of a query."),
		metric.WithExplicitBucketBoundaries(durationBuckets()...),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: query metrics: %w", err)
	}

	return &queryTracer{
		tracer: tracers.Tracer(scope), duration: duration,
	}, nil
}

// TraceQueryStart implements [pgx.QueryTracer].
func (q *queryTracer) TraceQueryStart(
	ctx context.Context,
	_ *pgx.Conn,
	data pgx.TraceQueryStartData,
) context.Context {
	start := queryStart{at: time.Now(), span: nil, name: queryName(data.SQL)}

	if trace.SpanContextFromContext(ctx).IsValid() {
		//nolint:spancheck // TraceQueryEnd ends the span.
		ctx, start.span = q.tracer.Start(ctx, "SQL "+start.name,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				systemKey.String(postgresql), queryKey.String(start.name),
			),
		)
	}

	return context.WithValue(ctx, queryStartKey{}, start)
}

// TraceQueryEnd implements [pgx.QueryTracer].
func (q *queryTracer) TraceQueryEnd(
	ctx context.Context,
	_ *pgx.Conn,
	data pgx.TraceQueryEndData,
) {
	start, ok := ctx.Value(queryStartKey{}).(queryStart)
	if !ok {
		return
	}

	fault := faultOf(data.Err)

	q.duration.Record(ctx, time.Since(start.at).Seconds(),
		metric.WithAttributes(
			systemKey.String(postgresql), queryKey.String(start.name),
		),
		metric.WithAttributes(fault...),
	)

	if start.span == nil {
		return
	}

	if data.Err != nil {
		start.span.SetAttributes(fault...)
		start.span.SetStatus(codes.Error, "")
	}

	start.span.End()
}

// faultOf returns the attributes of the error of a query: its SQLSTATE when
// PostgreSQL refused it, else its kind.
func faultOf(err error) []attribute.KeyValue {
	if err == nil {
		return nil
	}

	if fault, ok := errors.AsType[*pgconn.PgError](err); ok {
		return []attribute.KeyValue{
			errorTypeKey.String(fault.Code), sqlStateKey.String(fault.Code),
		}
	}

	kind := "other"

	switch {
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		kind = "timeout"
	default:
	}

	return []attribute.KeyValue{errorTypeKey.String(kind)}
}

// queryName returns the name of a query: the one of its first line, else its
// SQL command.
func queryName(query string) string {
	query = strings.TrimSpace(query)

	named, isNamed := strings.CutPrefix(query, queryNamePrefix)
	if isNamed {
		return firstWord(named)
	}

	return strings.ToUpper(firstWord(query))
}

// firstWord returns the first word of text, or "none".
func firstWord(text string) string {
	for word := range strings.FieldsSeq(text) {
		return word
	}

	return "none"
}

// ObservePool measures the connections of the pool of database: how many are
// used and how many are idle.
func ObservePool(meters metric.MeterProvider, database *sql.DB) error {
	_, err := meters.Meter(scope).Int64ObservableUpDownCounter(
		"db.client.connection.count",
		metric.WithUnit("{connection}"),
		metric.WithDescription("Connections of the pool, by state."),
		metric.WithInt64Callback(func(
			_ context.Context, observer metric.Int64Observer,
		) error {
			stats := database.Stats()
			observer.Observe(int64(stats.InUse),
				metric.WithAttributes(stateKey.String("used")))
			observer.Observe(int64(stats.Idle),
				metric.WithAttributes(stateKey.String("idle")))

			return nil
		}),
	)
	if err != nil {
		return fmt.Errorf("telemetry: pool metrics: %w", err)
	}

	return nil
}
