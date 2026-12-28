//go:build !unit && !integration

package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/evcorehq/ocpp-gateway/telemetry"
)

// Start the telemetry of a program without a collector. A record that is
// logged with the context of a span carries the trace_id of the span.
func Example() {
	ctx := context.Background()

	var log bytes.Buffer

	program, err := telemetry.Start(ctx, telemetry.Config{
		Endpoint:  nil, // no collector
		LogOutput: &log,
		Service:   "ocpp-gateway",
		Version:   "v0.1.0",
		Instance:  "gateway-a",
		LogLevel:  slog.LevelInfo,
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	spanCtx, span := program.TracerProvider().Tracer("example").
		Start(ctx, "Connect")
	program.Logger().InfoContext(spanCtx, "station connected")
	span.End()

	err = program.Shutdown(ctx)
	if err != nil {
		fmt.Println(err)

		return
	}

	var line map[string]any

	err = json.Unmarshal(log.Bytes(), &line)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(line["msg"])
	fmt.Println(line["trace_id"] == span.SpanContext().TraceID().String())
	// Output:
	// station connected
	// true
}
