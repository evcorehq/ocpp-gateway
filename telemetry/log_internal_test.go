//go:build !functional && !integration

package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

const (
	// The ids are the example of W3C Trace Context section 3.2.
	testTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpanID  = "00f067aa0ba902b7"
	once        = 1
)

var errLost = errors.New("collector away")

// jsonHandler returns a JSON handler for every level, and its output.
func jsonHandler() (slog.Handler, *bytes.Buffer) {
	output := &bytes.Buffer{}

	return slog.NewJSONHandler(output, &slog.HandlerOptions{
		AddSource: false, Level: slog.LevelDebug, ReplaceAttr: nil,
	}), output
}

func TestTraceIDHandler(t *testing.T) {
	t.Parallel()

	traceID, _ := trace.TraceIDFromHex(testTraceID)
	spanID, _ := trace.SpanIDFromHex(testSpanID)
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(
		trace.SpanContextConfig{
			TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
			TraceState: trace.TraceState{}, Remote: false,
		},
	))
	next, output := jsonHandler()
	logger := slog.New(withTraceIDs(next)).With("station_id", "CP001")

	logger.InfoContext(ctx, "in a trace")

	var line map[string]any

	err := json.Unmarshal(output.Bytes(), &line)
	if err != nil {
		t.Fatal(err)
	}

	if line["trace_id"] != testTraceID || line["span_id"] != testSpanID ||
		line["station_id"] != "CP001" {
		t.Errorf("line = %v, want the trace, the span and the station", line)
	}

	output.Reset()
	logger.InfoContext(t.Context(), "outside a trace")

	if strings.Contains(output.String(), "trace_id") {
		t.Errorf("line without a span has a trace_id: %s", output)
	}
}

func TestLevelHandler(t *testing.T) {
	t.Parallel()

	next, output := jsonHandler()
	logger := slog.New(atLeast(slog.LevelWarn, next)).
		With("key", "value").WithGroup("group")

	logger.Info("dropped")
	logger.Warn("kept")

	if got := output.String(); strings.Contains(got, "dropped") ||
		!strings.Contains(got, "kept") {
		t.Errorf("output = %s, want only the warning", got)
	}
}

// A collector that is away gives one warning, not one for each batch.
func TestFaultLog(t *testing.T) {
	t.Parallel()

	next, output := jsonHandler()
	faults := newFaultLog(slog.New(next))

	faults.Handle(errLost)
	faults.Handle(errLost)

	if got := strings.Count(output.String(), errLost.Error()); got != once {
		t.Errorf("warnings = %d, want 1: %s", got, output)
	}
}
