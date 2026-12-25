// Package traceparent carries the trace of a message in the gateway contract.
//
// The traceparent field of GatewayMessage and CoreMessage has the form of the
// W3C Trace Context header (https://www.w3.org/TR/trace-context/). The sender
// fills it with [FromContext]; the receiver goes on with that trace through
// [NewContext].
//
// The package uses only the OpenTelemetry API. Without OpenTelemetry in the
// program, the field stays empty.
package traceparent

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// key is the name of the header in W3C Trace Context.
const key = "traceparent"

// FromContext returns the traceparent of the span in ctx, or "" when ctx has
// none.
func FromContext(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)

	return carrier.Get(key)
}

// NewContext returns ctx with the span that value names as its parent, in
// place of the span that ctx holds. An empty or invalid value gives a ctx
// without a span, so the next span starts a new trace.
func NewContext(ctx context.Context, value string) context.Context {
	return propagation.TraceContext{}.Extract(
		trace.ContextWithSpanContext(ctx, trace.SpanContext{}),
		propagation.MapCarrier{key: value},
	)
}
