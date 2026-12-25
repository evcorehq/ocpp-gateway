//go:build !functional && !integration

package traceparent_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/evcorehq/ocpp-gateway/traceparent"
	"go.opentelemetry.io/otel/trace"
)

// valid is the example of W3C Trace Context section 3.2.
const valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestNewContext(t *testing.T) {
	t.Parallel()

	outer := traceparent.NewContext(t.Context(), valid)

	for name, test := range map[string]struct{ value, want string }{
		"valid":   {value: valid, want: valid},
		"empty":   {value: "", want: ""},
		"invalid": {value: "00-zz-00f067aa0ba902b7-01", want: ""},
		"zero trace id": {
			value: "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
			want:  "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The span that the context already holds never shows through.
			ctx := traceparent.NewContext(outer, test.value)
			if got := traceparent.FromContext(ctx); got != test.want {
				t.Errorf("FromContext() = %q, want %q", got, test.want)
			}
		})
	}
}

// The receiver goes on with the trace of the sender.
func ExampleNewContext() {
	ctx := traceparent.NewContext(
		context.Background(),
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	)

	fmt.Println(trace.SpanContextFromContext(ctx).TraceID())
	fmt.Println(traceparent.FromContext(ctx))
	// Output:
	// 4bf92f3577b34da6a3ce929d0e0e4736
	// 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
}
