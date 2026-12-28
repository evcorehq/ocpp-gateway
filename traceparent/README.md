# traceparent

```go
import "github.com/evcorehq/ocpp-gateway/traceparent"
```

Package traceparent carries the trace of a message in the gateway contract.

The traceparent field of GatewayMessage and CoreMessage has the form of the W3C
Trace Context header (<https://www.w3.org/TR/trace-context/>). The sender fills
it with [FromContext]; the receiver goes on with that trace through
[NewContext].

The package uses only the OpenTelemetry API. Without OpenTelemetry in the
program, the field stays empty.

## Example

The receiver goes on with the trace of the sender.

```go
ctx := traceparent.NewContext(
    context.Background(),
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
)

fmt.Println(trace.SpanContextFromContext(ctx).TraceID())
fmt.Println(traceparent.FromContext(ctx))
```

Output:

```text
4bf92f3577b34da6a3ce929d0e0e4736
00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
```

## Reference

| Name | What it is |
| --- | --- |
| [`FromContext`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/traceparent#FromContext) | FromContext returns the traceparent of the span in ctx, or "" when ctx has none. |
| [`NewContext`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/traceparent#NewContext) | NewContext returns ctx with the span that value names as its parent, in place of the span that ctx holds. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/traceparent).
This package is part of [`ocpp-gateway`](../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[FromContext]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/traceparent#FromContext
[NewContext]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/traceparent#NewContext
