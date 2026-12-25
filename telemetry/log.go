package telemetry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// The log keys of the ids of a span.
const (
	traceIDKey = "trace_id"
	spanIDKey  = "span_id"
)

// faultPause is the shortest time between two log lines about faults of the
// OpenTelemetry SDK. A collector that is away gives one every few seconds.
const faultPause = time.Minute

// traceIDHandler adds the ids of the span in the context to each record.
type traceIDHandler struct {
	next slog.Handler
}

// withTraceIDs returns next with the ids of the span on each record.
func withTraceIDs(next slog.Handler) traceIDHandler {
	return traceIDHandler{next: next}
}

// Enabled implements [slog.Handler].
func (h traceIDHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

// Handle implements [slog.Handler].
func (h traceIDHandler) Handle(ctx context.Context, record slog.Record) error {
	span := trace.SpanContextFromContext(ctx)
	if span.IsValid() {
		record = record.Clone()
		record.AddAttrs(
			slog.String(traceIDKey, span.TraceID().String()),
			slog.String(spanIDKey, span.SpanID().String()),
		)
	}

	//nolint:wrapcheck // The handler passes the error of the next one.
	return h.next.Handle(ctx, record)
}

// WithAttrs implements [slog.Handler].
func (h traceIDHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return withTraceIDs(h.next.WithAttrs(attrs))
}

// WithGroup implements [slog.Handler].
func (h traceIDHandler) WithGroup(name string) slog.Handler {
	return withTraceIDs(h.next.WithGroup(name))
}

// levelHandler drops the records under a level.
type levelHandler struct {
	slog.Handler

	level slog.Level
}

// atLeast returns next without the records under level.
func atLeast(level slog.Level, next slog.Handler) levelHandler {
	return levelHandler{Handler: next, level: level}
}

// Enabled implements [slog.Handler].
func (h levelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.level && h.Handler.Enabled(ctx, level)
}

// WithAttrs implements [slog.Handler].
func (h levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return atLeast(h.level, h.Handler.WithAttrs(attrs))
}

// WithGroup implements [slog.Handler].
func (h levelHandler) WithGroup(name string) slog.Handler {
	return atLeast(h.level, h.Handler.WithGroup(name))
}

// faultLog logs the errors of the OpenTelemetry SDK, at most one in each
// faultPause.
type faultLog struct {
	last   time.Time
	logger *slog.Logger
	mu     sync.Mutex
}

// newFaultLog returns a faultLog that writes to logger.
func newFaultLog(logger *slog.Logger) *faultLog {
	return &faultLog{last: time.Time{}, logger: logger, mu: sync.Mutex{}}
}

// Handle implements the ErrorHandler of OpenTelemetry.
func (f *faultLog) Handle(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if !f.last.IsZero() && time.Since(f.last) < faultPause {
		return
	}

	f.last = time.Now()
	f.logger.Warn("telemetry lost", slog.Any("error", err))
}
