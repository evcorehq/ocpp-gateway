# ocpp-gateway

[![CI](https://github.com/evcorehq/ocpp-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/evcorehq/ocpp-gateway/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocpp-gateway.svg)](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway)
[![Go version](https://img.shields.io/github/go-mod/go-version/evcorehq/ocpp-gateway?logo=go)](#requirements)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`ocpp-gateway` joins the station WebSockets to the OCPP core: it holds the
sockets and moves raw OCPP-J text through a queue, unread.

> **Status:** in development, before v1.0.0. The API can change in any
> commit. Other repositories pin this module by commit until v1.0.0.
> [CHANGELOG.md](CHANGELOG.md) lists each change.

## Overview

`ocpp-gateway` is the program that holds the WebSocket connections of the
charging stations. It always runs apart from the core (`evcorehq/ocpp`), so a
restart or a deploy of the core does not drop a single station connection.

The gateway moves OCPP-J text frames between each station and the core, and
reads none of them. The two programs talk through a queue, keyed by the
operator and the station identity. Each message on the queue is one message of
the gateway contract: Connect, ConnectResult, Frame, Send, Closed and Close.
PostgreSQL carries the queue by default; NATS JetStream or Kafka take over by
setting.

| It does | It never does, and who does |
| --- | --- |
| Accepts station connections on its listener, with TLS for security profiles 2 and 3 | Parse or validate an OCPP-J message: `ocpp16j`, `ocpp201j`, `ocpp21j` in the core |
| Serves the WebSocket through `ocppj-ws` | Track a pending CALL, a timeout or the message order: `ocppcore` |
| Sends Connect with the handshake facts, then completes or refuses the upgrade as the core answers | Decide whether a station may connect: the core, with `ocppsecurity` |
| Moves each text frame to the core (Frame) and back (Send), raw | Know which stations exist or pick the version engine: `evcorehq/ocpp` |
| Reports a closed socket (Closed) and closes one on request (Close) | Define the gateway contract: `ocppapi` |
| Drains before it stops: takes no new station and closes its sockets a few at a time | Hold any OCPP session state |

`ocpp-gateway` is one piece of the evcore OCPP engine. Every piece can be used
alone, by any project.

## Requirements

- Go 1.26 or later.

## Install

Install the program:

```sh
go install github.com/evcorehq/ocpp-gateway/cmd/ocpp-gateway@latest
```

Or build the container image:

```sh
docker build -t ocpp-gateway .
```

## Usage

```sh
OCPP_DATABASE_URL=postgres://ocpp@localhost:5432/ocpp ocpp-gateway
```

The gateway reads its settings from environment variables. Each setting
changes infrastructure only, never protocol behaviour. It stops cleanly on
SIGINT or SIGTERM.

| Variable | Required | What it does |
| --- | --- | --- |
| `OCPP_DATABASE_URL` | Yes | PostgreSQL 19 or later. It also carries the queue unless `OCPP_QUEUE_URL` is set |
| `OCPP_QUEUE_URL` | No | NATS JetStream (`nats://`) or Kafka (`kafka://`) for the queue. Empty: the queue runs in PostgreSQL |
| `OCPP_GATEWAY_ID` | No | Name of this gateway node on the queue. The core sends a station's answers to the node that holds its socket. Default: the host name, so a node that restarts in place keeps its id |
| `OCPP_STATION_LISTEN_ADDRESS` | No | Where stations connect. Default `:9000` |
| `OCPP_TLS_CERT_FILE` | No | PEM certificate chain of the gateway. With the key, it turns on wss for security profiles 2 and 3. It may hold more than one certificate |
| `OCPP_TLS_KEY_FILE` | No | PEM private key of each certificate, in any order |
| `OCPP_TLS_CERT_DIR` | No | Folder with the certificate chain and the key of each further host name: `<host name>.crt` and `<host name>.key`. It needs `OCPP_TLS_CERT_FILE`, which serves every other name |
| `OCPP_STATION_DOMAIN` | No | Domain whose subdomains are the operators, for example `example.com`. Empty: every station belongs to the operator `default` |
| `OCPP_STATION_CA_FILE` | No | PEM bundle of the CAs trusted for station client certificates (security profile 3). It may hold more than one CA. Each certificate must be a CA |
| `OCPP_LOG_LEVEL` | No | `debug`, `info`, `warn` or `error`. Default `info` |
| `OCPP_TELEMETRY_ENDPOINT` | No | Base URL of an OTLP/HTTP collector, for example `http://localhost:4318`. The gateway sends its traces, metrics and logs there. Empty: nothing is sent |

The program logs JSON to standard error. It exits with code 2 when a
setting is wrong, and lists every wrong setting at once.

With TLS on, the gateway accepts TLS 1.2 and later with the cipher suites of
the OCPP 1.6 Security Whitepaper (A00.FR.317). To serve every station, put an
RSA and an ECDSA certificate in the same file. Each one needs the FQDN of the
CSMS as its commonName (A00.FR.510). The gateway refuses to start with a
certificate that breaks a rule. The whitepaper also asks for an
organizationName (A00.FR.509). The gateway accepts a certificate without one,
because many public CAs do not add it.

Several operators can share one engine (ADR 0040 of `evcorehq/ocpp`). With
`OCPP_STATION_DOMAIN=example.com`, the stations of the operator with the slug
`energia-sur` connect to `wss://energia-sur.example.com/<identity>`. A host
name outside the domain belongs to the operator `default`. Each operator needs
a certificate for its exact host name, because a station refuses a wildcard
certificate (A00.FR.412). Put it in `OCPP_TLS_CERT_DIR`. The gateway reads a
new or changed file at the next connection, without a restart. When it cannot
use a file, it logs a warning and keeps the last good certificate.

One gateway serves one port, plain or TLS. For stations on security profile 0
or 1 next to stations on profile 2, run two gateways on the same database. The
core checks the profile and the password of each station.

The queue runs in PostgreSQL, on the database of `OCPP_DATABASE_URL`. The
core creates the queue tables (`queue_message`, `queue_node`) with its
migrations; the gateway creates none and waits for them. It opens the
station listener only after its first heartbeat on the queue, so a station
never connects to a node that cannot reach the core. `OCPP_QUEUE_URL` is
refused for now: NATS JetStream and Kafka come later.

On SIGINT or SIGTERM the gateway takes no new station, closes every socket
with `1001 Going Away`, tells the core with Closed, and exits within 10
seconds (ADR 0030 section 8 of `evcorehq/ocpp`). A telemetry collector that
does not answer adds up to 3 seconds.

While the core is away, every socket stays open: the frames of a station
wait in the queue, or in memory while the queue itself is down, and go out
in order when it is back. A socket closes with `1011` only past 30 seconds,
16 frames or 2 MiB (ADR 0030 section 2).

## Telemetry

The gateway records what it does with [OpenTelemetry](https://opentelemetry.io/)
(ADR 0037 of `evcorehq/ocpp`):

- **Traces**: one for each connection request, frame, close and node
  heartbeat, with its SQL queries. The trace goes on in the core.
- **Metrics**: open connections, connection requests by HTTP status, frame
  size by direction, query duration, database connections and the Go runtime.
  No metric names a station.
- **Logs**: one line when a station connects, is refused or closes, and one for
  each problem. Each line written for a message has its `trace_id`, also
  without a collector.

The gateway never records a frame, an Authorization header, a certificate or
the arguments of a query. It records every trace: do the sampling, and the
login to a commercial backend, in the collector. The `OTEL_EXPORTER_*` and
`OTEL_TRACES_SAMPLER` variables have no effect on the endpoint, the headers or
the sampling.

## Packages

| Package | What it holds |
| --- | --- |
| `ocppgateway` | The gateway settings |
| `queue` | The queue port that carries the gateway contract, shared by the gateway and the core: order per station, one consumer per station at a time, at least once, a sequence per message, the station lock of the Command API, node heartbeats with a boot id, and the backlog of a station (ADR 0030 of `evcorehq/ocpp`) |
| `queue/memory` | The in-memory backend, for tests and for programs that run both ends in one process |
| `queue/postgres` | The PostgreSQL 19 backend, the default: tables `queue_message` and `queue_node`, created by its migrations, which the core runs with golang-migrate (version table `migration_queue`) |
| `queue/queuetest` | The checks every queue backend must pass |
| `relay` | The station side: serves each socket with `ocppj-ws`, publishes Connect, Frame and Closed, applies ConnectResult, Send and Close, and drains on stop |
| `telemetry` | Sets up OpenTelemetry for the gateway and the core: the traces, metrics and logs of a program, and the tracer of its SQL queries |
| `traceparent` | Carries the trace of a message in the gateway contract (W3C Trace Context) |

## Dependencies

The standard library comes first. This module uses only these outside
modules:

| Module | Why |
| --- | --- |
| `github.com/evcorehq/ocppj-ws` | Serves the station WebSockets (transport only) |
| `github.com/evcorehq/ocppapi` | The gateway contract messages |
| `github.com/evcorehq/ocppsecurity` | The TLS configuration that the OCPP 1.6 Security Whitepaper asks for |
| `google.golang.org/protobuf` | Encodes the gateway contract messages on the queue |
| `github.com/jackc/pgx/v5` | The program only: the PostgreSQL driver behind `database/sql` (ADR 0020 of `evcorehq/ocpp`) |
| `go.opentelemetry.io/otel` | The OpenTelemetry API, which `relay` and `traceparent` use, and the SDK and OTLP/HTTP exporters, which only `telemetry` uses (ADR 0037 of `evcorehq/ocpp`) |
| `go.opentelemetry.io/contrib` | `telemetry` only: the bridge from `log/slog` and the metrics of the Go runtime |
| `github.com/evcorehq/testkit` | Tests only: a PostgreSQL 19 database per integration test, through testcontainers-go (ADR 0029 of `evcorehq/ocpp`) |

The tests also use `github.com/coder/websocket`, the library under
`ocppj-ws`, as the client side of a station socket. gRPC comes in
through `ocppapi`. The PostgreSQL backend uses `database/sql` only, so
any driver can run it; the program opens it with pgx.

## Documentation

- [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway): the API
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
