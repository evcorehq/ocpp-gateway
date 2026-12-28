# telemetry

```go
import "github.com/evcorehq/ocpp-gateway/telemetry"
```

Package telemetry sets up OpenTelemetry for the programs of the engine: the
gateway and the core. It sends their traces, metrics and logs to one OTLP/HTTP
collector (ADR 0037 of github.com/evcorehq/ocpp).

A program calls [Start] once and gives the providers of the [Telemetry] to the
packages that record: they use only the OpenTelemetry API. It stops with
[Telemetry.Shutdown].

The package reference also explains:

- [Without a collector](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#hdr-Without_a_collector)
- [With a collector](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#hdr-With_a_collector)
- [What must not go into telemetry](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#hdr-What_must_not_go_into_telemetry)

## Example

Start the telemetry of a program without a collector. A record that is logged
with the context of a span carries the trace_id of the span.

```go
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
```

Output:

```text
station connected
true
```

## Config

| Field | Type | What it holds |
| --- | --- | --- |
| `Endpoint` | `*url.URL` | Endpoint is the base URL of the OTLP/HTTP collector. Nil: nothing is sent. |
| `LogOutput` | `io.Writer` | LogOutput takes the log as JSON, one line for each record. The program gives it os.Stderr. |
| `Service` | `string` | Service is the name of the program, for example "ocpp-gateway". |
| `Version` | `string` | Version is the version of the program. |
| `Instance` | `string` | Instance tells this instance of the program from the others. Empty: the telemetry names none. |
| `LogLevel` | `slog.Level` | LogLevel is the lowest level that is logged, on LogOutput and to the collector. |

## Reference

| Name | What it is |
| --- | --- |
| [`NewQueryTracer`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#NewQueryTracer) | NewQueryTracer returns the tracer to set on the pgx connection config. |
| [`ObservePool`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#ObservePool) | ObservePool measures the connections of the pool of database: how many are used and how many are idle. |
| [`Config`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Config) | Config says who the program is and where its telemetry goes. |
| [`Telemetry`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Telemetry) | Telemetry holds the providers of one program. |
| [`Start`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Start) | Start sets up the logs, the traces and the metrics of the program. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry).
This package is part of [`ocpp-gateway`](../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Start]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Start
[Telemetry.Shutdown]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Telemetry.Shutdown
[Telemetry]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/telemetry#Telemetry
