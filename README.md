# ocpp-gateway

[![CI](https://github.com/evcorehq/ocppgateway/actions/workflows/ci.yml/badge.svg)](https://github.com/evcorehq/ocppgateway/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppgateway.svg)](https://pkg.go.dev/github.com/evcorehq/ocppgateway)
[![Go version](https://img.shields.io/github/go-mod/go-version/evcorehq/ocppgateway?logo=go)](#requirements)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`ocpp-gateway` joins the station WebSockets to the OCPP core: it holds the
sockets and moves raw OCPP-J text through a queue, unread.

> **Status:** in development, before v1.0.0. The API can change in any
> commit. Other repositories pin this module by commit until v1.0.0.
> [CHANGELOG.md](CHANGELOG.md) lists each change.

## Overview

`ocpp-gateway` is the program that holds the WebSocket connections of the
charging stations. In a large install it runs apart from the core
(`evcorehq/ocpp`), so a restart or a deploy of the core does not drop a single
station connection. In a small install, the core runs the package `server` of
this module in its own process, without a queue server.

The gateway moves OCPP-J text frames between each station and the core, and
reads none of them. They talk through a queue, keyed by the
operator and the station identity. Each message on the queue is one message of
the gateway contract: Connect, ConnectResult, Frame, FrameHandled, Send, Closed,
Close and the heartbeat of the node. The queue is the port of
[ocppqueue](https://github.com/evcorehq/ocppqueue), and one setting selects the
queue server. The gateway uses no database.

| It does | It never does, and who does |
| --- | --- |
| Accepts station connections on its listener, with TLS for security profiles 2 and 3 | Parse or validate an OCPP-J message: `ocpp16j`, `ocpp201j`, `ocpp21j` in the core |
| Serves the WebSocket through `ocppws` | Track a pending CALL, a timeout or the message order: `ocppcore` |
| Sends Connect with the handshake facts, then completes or refuses the upgrade as the core answers | Decide whether a station may connect: the core, with `ocppsecurity` |
| Moves each text frame to the core (Frame) and back (Send), raw | Know which stations exist or pick the version engine: `evcorehq/ocpp` |
| Reports a closed socket (Closed) and closes one on request (Close) | Define the gateway contract: `ocppapi` |
| Drains before it stops: takes no new station and closes all its sockets at once | Hold any OCPP session state |

`ocpp-gateway` is one piece of the evcore OCPP engine. Every piece can be used
alone, by any project.

## Requirements

- Go 1.26 or later.
- A Redis or Valkey server for the queue, which the core uses too. It needs
  `appendonly yes` and `maxmemory-policy noeviction`, so it loses no message.

## Install

Install the program:

```sh
go install github.com/evcorehq/ocppgateway/cmd/ocpp-gateway@latest
```

Or build the container image:

```sh
docker build -t ocpp-gateway .
```

## Usage

```sh
OCPP_QUEUE_URL=redis://localhost:6379/0 ocpp-gateway
```

The gateway reads its settings from environment variables. Each setting
changes infrastructure only, never protocol behaviour. It stops cleanly on
SIGINT or SIGTERM.

| Variable | Required | What it does |
| --- | --- | --- |
| `OCPP_QUEUE_URL` | Yes | The queue server: Redis or Valkey, as `redis://`, `rediss://` with TLS, or `unix://` for a Unix socket. The core must use the same one |
| `OCPP_GATEWAY_ID` | No | Name of this gateway node on the queue. The core sends a station's answers to the node that holds its socket. Default: the host name with the listen address, for example `csms-1:9000`, so a node that restarts in place keeps its id. Two gateways need two ids |
| `OCPP_STATION_LISTEN_ADDRESS` | No | Where stations connect. Default `:9000` |
| `OCPP_STATION_TLS_LISTEN_ADDRESS` | No | A second address, for wss only. The stations at `OCPP_STATION_LISTEN_ADDRESS` then speak plain ws. It needs `OCPP_TLS_CERT_FILE`. Empty: there is one address, for ws or for wss |
| `OCPP_TLS_CERT_FILE` | No | PEM certificate chain of the gateway. With the key, it turns on wss for security profiles 2 and 3. It may hold more than one certificate |
| `OCPP_TLS_KEY_FILE` | No | PEM private key of each certificate, in any order |
| `OCPP_TLS_CERT_DIR` | No | Folder with the certificate chain and the key of each further host name: `<host name>.crt` and `<host name>.key`. It needs `OCPP_TLS_CERT_FILE`, which serves every other name |
| `OCPP_STATION_DOMAIN` | No | Domain whose subdomains are the operators, for example `example.com`. Empty: every station belongs to the operator `default` |
| `OCPP_STATION_CA_FILE` | No | PEM bundle of the CAs trusted for station client certificates (security profile 3). It may hold more than one CA. Each certificate must be a CA. It needs `OCPP_STATION_CRL_FILE` |
| `OCPP_STATION_CRL_FILE` | With `OCPP_STATION_CA_FILE` | PEM file with the certificate revocation list (CRL) of each of these CAs, and of each intermediate CA. The gateway refuses a station certificate that its CA revoked, or whose CA has no current list in the file (A00.FR.705) |
| `OCPP_LOG_LEVEL` | No | `debug`, `info`, `warn` or `error`. Default `info` |
| `OCPP_TELEMETRY_ENDPOINT` | No | Base URL of an OTLP/HTTP collector, for example `http://localhost:4318`. The gateway sends its traces, metrics and logs there. Empty: nothing is sent |

The program logs JSON to standard error. It exits with code 2 when a
setting is wrong, and lists every wrong setting at once.

With TLS on, the gateway accepts TLS 1.2 and later with the cipher suites of
the OCPP 1.6 Security Whitepaper (A00.FR.317). To serve every station, put an
RSA and an ECDSA certificate in the same file. Each one needs the FQDN of the
CSMS as its commonName (A00.FR.510) and the name of the CSMS operator as its
organizationName (A00.FR.509). The gateway refuses to start with a certificate
that breaks a rule. A domain-validated certificate, for example from Let's
Encrypt, has no organizationName. Use an organization-validated one, or
[make one with a CA of your own](https://github.com/evcorehq/ocpp/blob/main/docs/certificates.md).

A station of security profile 3 connects with a certificate of a CA in
`OCPP_STATION_CA_FILE`. The CSMS must verify with the CA that the certificate is
still valid (A00.FR.705). So copy each new revocation list of the CA to
`OCPP_STATION_CRL_FILE`, before the `nextUpdate` of the last one. The gateway
reads the file again when it changed, without a restart. It never downloads a
list. When the list of a CA is too old, or missing, it refuses every new
connection with a certificate of that CA. A station that is already connected
stays connected.

Several operators can share one engine (ADR 0040 of `evcorehq/ocpp`). With
`OCPP_STATION_DOMAIN=example.com`, the stations of the operator with the slug
`energia-sur` connect to `wss://energia-sur.example.com/<identity>`. A host
name outside the domain belongs to the operator `default`. Each operator needs
a certificate for its exact host name, because a station refuses a wildcard
certificate (A00.FR.412). Put it in `OCPP_TLS_CERT_DIR`. The gateway reads a
new or changed file at the next connection, without a restart. When it cannot
use a file, it logs a warning and keeps the last good certificate of that host
name. Without one, the stations get the certificate of `OCPP_TLS_CERT_FILE`.

For stations on security profile 0 or 1 next to stations on profile 2 or 3, set
`OCPP_STATION_TLS_LISTEN_ADDRESS`, for example to `:9443`. One gateway then
serves ws on one port and wss on the other. The core checks the profile and the
password of each station. It refuses a station with profile 2 or 3 on the plain
port, and one with profile 1 on the port with TLS.

Several gateways can share a queue server. When you set `OCPP_GATEWAY_ID`, give
each its own: the core takes a second gateway with the same id for a restart of
the first, and ends its stations.

The gateway opens the station listener only after its first heartbeat is on the
queue, so a station never connects to a node that cannot reach the core. When
the queue server does not answer at the start, the gateway exits with code 1.

On SIGINT or SIGTERM the gateway takes no new station, closes every socket
with `1001 Going Away`, tells the core with Closed, and exits within 10
seconds (ADR 0030 section 8 of `evcorehq/ocpp`), also when the queue server or
the telemetry collector does not answer.

While the core is away, every socket stays open: the frames of a station
wait in the queue, or in memory while the queue itself is down, and go out
in order when it is back. A socket closes with `1011` only past 30 seconds or
2 MiB (ADR 0030 section 2). A frame counts until the core says that it is done
with it (FrameHandled), with 512 bytes more than its size.

A station that takes no data for 30 seconds is closed with `1011` too. Before that,
its frames and the Close of the core wait.

## Telemetry

The gateway records what it does with [OpenTelemetry](https://opentelemetry.io/)
(ADR 0037 of `evcorehq/ocpp`):

- **Traces**: one for each connection request, frame, close and node
  heartbeat. The trace goes on in the core.
- **Metrics**: open connections, connection requests by HTTP status, frame
  size by direction and the Go runtime.
  No metric names a station.
- **Logs**: one line when a station connects, is refused or closes, and one for
  each problem. Each line written for a message has its `trace_id`, also
  without a collector.

The gateway never records a frame, an Authorization header or a certificate. It
records every trace: do the sampling, and the
login to a commercial backend, in the collector. The `OTEL_EXPORTER_*` and
`OTEL_TRACES_SAMPLER` variables have no effect on the endpoint, the headers or
the sampling.

## Packages

| Package | What it holds |
| --- | --- |
| [`ocppgateway`](https://pkg.go.dev/github.com/evcorehq/ocppgateway) | The gateway settings |
| [`relay`](relay) | The station side: serves each socket with `ocppws`, publishes Connect, Frame and Closed, applies ConnectResult, FrameHandled, Send and Close, and drains on stop |
| [`server`](server) | The station listeners with `relay` behind them, from the start to the stop. For a program that runs the gateway and the core in one process |
| [`telemetry`](telemetry) | Sets up OpenTelemetry for the gateway and the core: the traces, metrics and logs of a program |
| [`traceparent`](traceparent) | Carries the trace of a message in the gateway contract (W3C Trace Context) |
| [`cmd/ocpp-gateway`](cmd/ocpp-gateway) | The gateway program |

## Dependencies

The standard library comes first. This module uses only these outside
modules:

| Module | Why |
| --- | --- |
| `github.com/evcorehq/ocppws` | Serves the station WebSockets (transport only) |
| `github.com/evcorehq/ocppapi` | The gateway contract messages |
| `github.com/evcorehq/ocppsecurity` | The TLS configuration that the OCPP 1.6 Security Whitepaper asks for |
| `google.golang.org/protobuf` | Encodes the gateway contract messages on the queue |
| `github.com/evcorehq/ocppqueue` | The queue port, and in the program its drivers for Redis and Valkey |
| `go.opentelemetry.io/otel` | The OpenTelemetry API, which `relay` and `traceparent` use, and the SDK and OTLP/HTTP exporters, which only `telemetry` uses (ADR 0037 of `evcorehq/ocpp`) |
| `go.opentelemetry.io/contrib` | `telemetry` only: the bridge from `log/slog` and the metrics of the Go runtime |
| `github.com/testcontainers/testcontainers-go` | Tests only: a Redis server for the integration test |

The tests also use `github.com/coder/websocket`, the library under
`ocppws`, as the client side of a station socket. gRPC comes in
through `ocppapi`.

## Documentation

- [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocppgateway): the API
  reference and the runnable examples.
- [docs/](docs/README.md): design notes and architecture decision records.
- [docs/testing.md](docs/testing.md): the testing policy: the test
  levels, what a change owes, and how to run each level.
- [AGENTS.md](AGENTS.md): the commands and rules for people and coding
  agents who change this repository.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). By opening a pull request you accept
the [Contributor License Agreement](CLA.md).

## License

[MIT](LICENSE), copyright Alexis Sánchez.
