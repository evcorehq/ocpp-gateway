# server

```go
import "github.com/evcorehq/ocppgateway/server"
```

Package server serves the stations of a gateway node: the station listeners, and
package relay behind them.

The program cmd/ocpp-gateway is this package with the settings, a queue server
and the telemetry. Use it in a program that also runs the core in the same
process ([ADR
0049](https://github.com/evcorehq/ocpp/blob/main/docs/adr/0049-small-install-in-one-program.md)
of evcorehq/ocpp). Both sides then share a queue in memory.

[Serve] beats on the queue, and opens the listeners only after the first beat,
so a station never connects to a node that cannot reach the queue. When its
context ends, it takes no new station, closes every socket with 1001 Going Away
and publishes Closed for each.

## Example

A program with the gateway and the core in one process gives both the same
broker. This one has no core, so it only asks the gateway for a page.

```go
package main

import (
    "context"
    "fmt"
    "net"
    "net/http"

    "github.com/evcorehq/ocppgateway"
    "github.com/evcorehq/ocppgateway/server"
    "github.com/evcorehq/ocppqueue/memory"
)

// A program with the gateway and the core in one process gives both the same
// broker. This one has no core, so it only asks the gateway for a page.
func main() {
    settings, err := ocppgateway.LoadStationSettings(func(string) string {
        return "" // the default of each setting; a program passes os.Getenv
    })
    if err != nil {
        fmt.Println(err)

        return
    }

    settings.StationListenAddress = "127.0.0.1:0"

    broker := memory.NewBroker()
    ctx, stop := context.WithCancel(context.Background())
    addresses := make(chan net.Addr, 1)
    ended := make(chan error, 1)

    go func() {
        ended <- server.Serve(ctx, broker.Open(), settings, server.Options{
            Listening: func(address net.Addr) { addresses <- address },
        })
    }()

    answer, err := http.DefaultClient.Do(newRequest(ctx, <-addresses))
    if err != nil {
        fmt.Println(err)
    } else {
        fmt.Println(answer.StatusCode)

        _ = answer.Body.Close()
    }

    stop()
    fmt.Println(<-ended)

}

// newRequest returns a request for a page of the gateway.
func newRequest(ctx context.Context, address net.Addr) *http.Request {
    request, err := http.NewRequestWithContext(
        ctx, http.MethodGet, "http://"+address.String()+"/CP001", http.NoBody,
    )
    if err != nil {
        panic(err)
    }

    return request
}
```

Output:

```text
426
<nil>
```

## Options

| Field | Type | What it holds |
| --- | --- | --- |
| `Logger` | `*slog.Logger` | Logger, when not nil, gets the lines of [relay.Options], and one for each listener. |
| `TracerProvider` | `trace.TracerProvider` | TracerProvider and MeterProvider, when not nil, get the traces and the metrics of [relay.Options]. |
| `MeterProvider` | `metric.MeterProvider` |  |
| `Listening` | `func(address net.Addr)` | Listening, when not nil, gets the address of each listener once every one is open. Serve calls it before it takes the first station. |

## Reference

| Name | What it is |
| --- | --- |
| [`Serve`](https://pkg.go.dev/github.com/evcorehq/ocppgateway/server#Serve) | Serve serves the stations of the gateway node in settings until ctx ends, and moves their frames to and from queue. |
| [`Options`](https://pkg.go.dev/github.com/evcorehq/ocppgateway/server#Options) | Options change what Serve reports. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocppgateway/server).
This package is part of [`ocppgateway`](../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Serve]: https://pkg.go.dev/github.com/evcorehq/ocppgateway/server#Serve
[relay.Options]: https://pkg.go.dev/github.com/evcorehq/ocppgateway/relay#Options
