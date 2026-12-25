//go:build !unit && !integration

package telemetry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

var errAway = errors.New("database away")

// secret stands for a value that a query or an error of PostgreSQL holds.
const secret = "DEADBEEF"

const (
	none  = 0
	first = 0
)

func TestQueryName(t *testing.T) {
	t.Parallel()

	for query, want := range map[string]string{
		"-- name: AddEvent :exec\nINSERT INTO event VALUES ($1)": "AddEvent",
		"\n\tselect 1": "SELECT",
		"begin":        "BEGIN",
		"":             "NONE",
		"-- name:":     "none",
	} {
		if got := queryName(query); got != want {
			t.Errorf("queryName(%q) = %q, want %q", query, got, want)
		}
	}
}

func TestFaultOf(t *testing.T) {
	t.Parallel()

	//nolint:exhaustruct_v5 // Only the code and the texts matter.
	refused := fmt.Errorf("add: %w", &pgconn.PgError{
		Code: "23505", Message: secret, Detail: secret,
	})

	for _, test := range []struct {
		err  error
		want string
	}{
		{err: refused, want: "23505"},
		{err: context.Canceled, want: "canceled"},
		{err: context.DeadlineExceeded, want: "timeout"},
		{err: errors.New(secret), want: "other"}, //nolint:err113 // Any error.
	} {
		got := attribute.NewSet(faultOf(test.err)...)

		value, _ := got.Value(errorTypeKey)
		if value.AsString() != test.want {
			t.Errorf("faultOf(%v) = %v, want %s", test.err, value, test.want)
		}

		if strings.Contains(
			got.Encoded(attribute.DefaultEncoder()), secret,
		) {
			t.Errorf("faultOf(%v) shows a value of the query", test.err)
		}
	}

	if faultOf(nil) != nil {
		t.Error("faultOf(nil) is not nil")
	}
}

// runQuery traces one query that ends with failure.
func runQuery(
	ctx context.Context,
	t *testing.T,
	tracers trace.TracerProvider,
	meters metric.MeterProvider,
	failure error,
) {
	t.Helper()

	queries, err := NewQueryTracer(tracers, meters)
	if err != nil {
		t.Fatal(err)
	}

	ctx = queries.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "SELECT $1", Args: []any{secret},
	})
	queries.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{
		CommandTag: pgconn.CommandTag{}, Err: failure,
	})
}

func TestQueryTracer(t *testing.T) {
	t.Parallel()

	spans := tracetest.NewSpanRecorder()
	tracers := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	ctx, parent := tracers.Tracer("test").Start(t.Context(), "message")

	runQuery(ctx, t, tracers, metricnoop.NewMeterProvider(), errAway)
	parent.End()

	query := spans.Ended()[first]
	if query.Name() != "SQL SELECT" || query.Status().Code != codes.Error ||
		query.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Errorf("query span = %q %v, want a failed SELECT of the message",
			query.Name(), query.Status())
	}

	set := attribute.NewSet(query.Attributes()...)
	if strings.Contains(set.Encoded(attribute.DefaultEncoder()), secret) {
		t.Error("the span holds an argument of the query")
	}
}

// A query outside a trace, such as a poll of the queue, gives a metric and no
// span.
func TestQueryTracer_outsideATrace(t *testing.T) {
	t.Parallel()

	spans := tracetest.NewSpanRecorder()
	tracers := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	runQuery(t.Context(), t, tracers, meters, nil)

	if got := spans.Ended(); len(got) > none {
		t.Errorf("spans outside a trace = %v, want none", got)
	}

	var data metricdata.ResourceMetrics

	err := reader.Collect(t.Context(), &data)
	if err != nil {
		t.Fatal(err)
	}

	if got := data.ScopeMetrics[first].Metrics[first].Name; got !=
		"db.client.operation.duration" {
		t.Errorf("metric = %q, want the duration of the query", got)
	}
}

func TestQueryTracer_endWithoutStart(t *testing.T) {
	t.Parallel()

	queries, err := NewQueryTracer(
		sdktrace.NewTracerProvider(), metricnoop.NewMeterProvider(),
	)
	if err != nil {
		t.Fatal(err)
	}

	queries.TraceQueryEnd(t.Context(), nil, pgx.TraceQueryEndData{
		CommandTag: pgconn.CommandTag{}, Err: nil,
	})
}
