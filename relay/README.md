# relay

```go
import "github.com/evcorehq/ocpp-gateway/relay"
```

Package relay joins the station WebSockets to the core. It is the working part
of the gateway program.

A [Relay] serves the station connections with ocppj-ws and moves every text
frame between the socket and the \[ocppgateway.Queue\], unread. It speaks the
gateway contract of ocppapi: it publishes Connect, Frame and Closed, and it
applies the ConnectResult, Send and Close that the core publishes. It never
parses an OCPP message and never decides whether a station may connect.

The package reference also explains:

- [Operators](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#hdr-Operators)
- [Connections](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#hdr-Connections)
- [Recovery](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#hdr-Recovery)
- [Telemetry](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#hdr-Telemetry)
- [Stopping](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#hdr-Stopping)

## Example

A gateway program runs the relay, opens the station listener once the relay is
ready, and drains the relay when it stops. The program uses the PostgreSQL
queue; this example uses the in-memory one.

```go
package main

import (
    "context"
    "fmt"
    "log/slog"
    "net/http"
    "os"
    "time"

    "github.com/evcorehq/ocpp-gateway/queue/memory"
    "github.com/evcorehq/ocpp-gateway/relay"
)

// Values of the example program.
const (
    // stationFrameLimit is the largest frame a station may send: 1 MiB.
    stationFrameLimit = 1 << 20
    // headerTimeout bounds the HTTP headers of the WebSocket handshake.
    headerTimeout = 10 * time.Second
)

// A gateway program runs the relay, opens the station listener once the
// relay is ready, and drains the relay when it stops. The program uses the
// PostgreSQL queue; this example uses the in-memory one.
func main() {
    logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

    end, err := memory.NewBroker().Gateway("gateway-1")
    if err != nil {
        fmt.Println(err)

        return
    }

    stations := relay.New(end, "gateway-1", relay.Options{
        Logger:         logger,
        TracerProvider: nil, // package telemetry gives both providers
        MeterProvider:  nil,
        StationDomain:  "",
        ConnectTimeout: relay.DefaultConnectTimeout,
        ReadLimit:      stationFrameLimit,
    })

    ctx, cancel := context.WithCancel(context.Background())
    ran := make(chan error)

    go func() { ran <- stations.Run(ctx) }()

    // The first beat is on the queue: stations may connect.
    <-stations.Ready()

    //nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
    server := &http.Server{
        Addr:              ":9000",
        Handler:           stations,
        ReadHeaderTimeout: headerTimeout,
    }

    _ = server // server.ListenAndServe() serves the stations.

    // On stop: drain the sockets, then stop beating and receiving.
    err = stations.Drain(context.Background())

    cancel()

    fmt.Println("drained:", err == nil)
    fmt.Println("run:", <-ran)
}
```

Output:

```text
drained: true
run: <nil>
```

## Options

| Field | Type | What it holds |
| --- | --- | --- |
| `Logger` | `*slog.Logger` | Logger, when not nil, gets a line for each station that connects, is refused or closes, and for each problem that the relay cannot return to a caller: a failed Receive, Publish or Beat, a message from the core that does not decode. The attribute "error" holds the error. No line holds a frame or an Authorization header. |
| `TracerProvider` | `trace.TracerProvider` | TracerProvider, when not nil, gets one trace for each connection request, each frame and each close. The trace goes to the core in the traceparent of the message, and the relay goes on with the trace of each message of the core. |
| `MeterProvider` | `metric.MeterProvider` | MeterProvider, when not nil, gets the open connections, the connection requests and the size of the frames. No metric names a station. |
| `StationDomain` | `string` | StationDomain is the domain whose subdomains are the slugs of the operators, in lower case. Empty means that every station belongs to the default operator. |
| `ConnectTimeout` | `time.Duration` | ConnectTimeout is how long the relay holds an upgrade for the ConnectResult of the core. Zero means [DefaultConnectTimeout]. |
| `ReadLimit` | `int64` | ReadLimit is the largest frame a station may send, in bytes. Zero means the ocppj-ws default, 1 MiB. |

## Reference

| Name | What it is |
| --- | --- |
| [`Options`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#Options) | Options change how a Relay works. |
| [`Relay`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#Relay) | Relay moves the frames of the station sockets to and from the queue. |
| [`New`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#New) | New returns a relay for the gateway node gatewayID on its end of the queue. |
| [`DefaultConnectTimeout`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#DefaultConnectTimeout) | DefaultConnectTimeout is how long the relay holds an upgrade for the ConnectResult of the core when Options.ConnectTimeout is zero. |
| [`ErrEmptyMessage`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#ErrEmptyMessage) | ErrEmptyMessage is logged on Options.Logger when the core sends a message with no ConnectResult, Send or Close in it. |
| [`ErrStationMismatch`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#ErrStationMismatch) | ErrStationMismatch is logged on Options.Logger when the core sends a message whose operator or station id differs from the station of the connection it names. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay).
This package is part of [`ocpp-gateway`](../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `pkgreadme`._

[DefaultConnectTimeout]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#DefaultConnectTimeout
[Relay]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/relay#Relay
