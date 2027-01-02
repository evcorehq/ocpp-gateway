# Changelog

All notable changes to this project are listed in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
with the section names of Conventional Changelog. The project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Features

- The package `server` runs the gateway inside another program, with the new
  `LoadStationSettings`. The core uses it to join both in one program (ADR 0049
  of `evcorehq/ocpp`).
- `OCPP_STATION_TLS_LISTEN_ADDRESS` opens a second port for wss, next to the one
  for ws. So stations on security profile 1 and on profile 2 or 3 need only one
  gateway.

### Bug Fixes

- The gateway declines an offer of WebSocket compression that RFC 7692 forbids:
  with a parameter twice, or with a window that is not 8 to 15. It also declines
  `server_max_window_bits`. A station without another offer stays connected, and
  its messages are not compressed.
  ([ocppws#37](https://github.com/evcorehq/ocppws/issues/37))
- `Relay.Drain` returns when the program closed the queue first. Before, each
  connection tried to publish its end once each second, without end.
  ([#55](https://github.com/evcorehq/ocppgateway/issues/55))
- A station that loses its connection while the queue is away for more than 30
  seconds is offline once the queue is back. Before, the core could show it as
  connected until it connected again.
  ([#52](https://github.com/evcorehq/ocppgateway/issues/52))
- A gateway built from this repository has the fixes of ocppsecurity and ocppws:
  two revocation lists with the same number and the same date both count, and a
  connection closes cleanly during a ping and a shutdown. An error of the queue no
  longer shows its password.
  ([#51](https://github.com/evcorehq/ocppgateway/issues/51))
- The gateway no longer keeps the frames of a station in memory after they are
  in the queue. Before, a burst of small frames and then large ones could keep
  far more than the 2 MiB for each station.
  ([#49](https://github.com/evcorehq/ocppgateway/pull/49))
- The gateway sees a new station revocation list that has the size and the
  modification time of the old one.
  ([#49](https://github.com/evcorehq/ocppgateway/pull/49))
- A station revocation list that is not usable is parsed once, not at each
  handshake.
  ([#49](https://github.com/evcorehq/ocppgateway/pull/49))
- `Settings.TLSConfig` accepts a nil logger. Before, an unusable revocation
  list or certificate then refused every station.
  ([#49](https://github.com/evcorehq/ocppgateway/pull/49))

### Documentation

- The testing guide names PostgreSQL 16, the oldest version that EVCore supports,
  in place of 19.

## [v0.4.1] - 2027-01-01

### Bug Fixes

- With the Redis driver, the time to take a message no longer grows with the
  number of messages in work.

## [v0.4.0] - 2026-12-31

### ⚠ BREAKING CHANGES

- The gateway does not start with a certificate without an organizationName
  (OCPP 1.6 Security Whitepaper, A00.FR.509; OCPP 2.0.1 and 2.1, A00.FR.509). A
  domain-validated certificate, for example from Let's Encrypt, has none. It
  does not use such a certificate in `OCPP_TLS_CERT_DIR` either: it logs a
  warning, and the stations of that host name get the certificate of
  `OCPP_TLS_CERT_FILE`. Replace these certificates before you upgrade.
- `OCPP_STATION_CA_FILE` needs the new `OCPP_STATION_CRL_FILE`, with the
  certificate revocation list of each station CA. The gateway refuses a station
  certificate that its CA revoked, or whose CA has no current list ("The CSMS
  SHALL verify the validity of the certificate with the certificate authority
  server", OCPP 2.0.1 and 2.1, A00.FR.705; OCPP 1.6, A00.FR.704). It reads the
  file again when it changes.

### Bug Fixes

- A station that connects at the moment of a shutdown gets the close code 1001,
  and the shutdown does not wait for it.
- The answer to a ping of a slow station goes out in the middle of a long
  message. Before, the connection ended after 5 seconds.
- A 2.1 station can send many SEND messages while its CALL waits (OCPP-J 2.1,
  section 4.2.4). The relay has no limit for the number of frames that wait any
  more. The limits of 2 MiB and 30 seconds stay, and each frame counts with 512
  bytes more than its size.
- A certificate file that the gateway could not read, for example because of its
  permission, is read again at the next handshake. Before, the base certificate
  stayed until the file changed.
- The headers of a handshake can have at most 16 KiB. Before, a client without a
  password could send 1 MiB.
- The gateway stops within 10 seconds when the queue server or the collector of
  the telemetry does not answer. Before, it could take twice as long.

### Build System

- The test of a drain that ends with its context holds the `Closed` message of
  the connection until `Drain` has returned. Before, that message could go out
  first, and the test failed at random.
- Each pull request runs the strictness suite of `ocpp-conformance`: rules of the
  OCPP spec against the real engine, built with the change. `AGENTS.md` says what
  to do when a rule fails.
- CI keeps the Go modules and the compiled code between runs, and skips its jobs
  on `main` when a pull request passed with the same files.
- `govulncheck` runs in the Test job of a pull request. The Security workflow
  runs every Sunday only.

## [v0.3.0] - 2026-12-30

### Features

- The gateway id defaults to the host name with the address of the listener, for
  example `csms-1:9000`. Before, two gateways on one host shared an id, and the
  core ended the stations of the first when the second started.

### Bug Fixes

- A station that does not read its socket is closed after 30 seconds. Before,
  its messages waited without a limit and a Close of the core did not reach it.
  Closed then has code 1011 and the reason "station does not read".
- A shutdown closes all stations at the same time. Before, it closed 32 at a
  time and could end before it reached the others.
- When no answer to Connect arrives, the gateway publishes Closed, so the core
  does not keep a station that is gone. The reason in Closed is the true one.
- An idle HTTP connection is closed after 10 seconds. Before, a client could
  keep connections open without a password.
- A host name with only one of its two certificate files gives one warning and
  uses the base certificate. Before, the gateway read the files again and warned
  at each handshake.

### Documentation

- `CONTRIBUTING.md` says when the module path needs the major version, such as
  `/v2`.

### Build System

- `scripts/release.sh` stops when the Full tests workflow did not pass for the
  files that it releases.
- CI and the Weekly workflow run the tests on the latest stable Go only. The
  other CI jobs still compile the module with the minimum version in `go.mod`.
- CI runs the short checks in one job. The Weekly workflow runs on Sundays and on
  `release/` branches, not on each merge to `main`. The Dependency Review
  workflow is removed; `govulncheck` still checks each pull request.
- The workflow Weekly is now Full tests, and Weekly Security is now Security.
- `make test-coverage` and `make test-bench` fail on macOS too when a test
  fails.
- `make test-fuzz` fails when a package does not compile. Before, it left out the
  fuzz targets of that package and passed.
- CI also shows the compile errors of `go vet` at their line in the pull request.
- CI shows the last diagnostic of a tool also when its output has no line break
  at the end.
- Update `ocppapi` to v0.10.0, `ocppqueue` to v0.1.1, `ocppsecurity` to v0.2.1
  and `ocppws` to v0.3.1.
- `scripts/release.sh` also stops for an untracked file, and removes the local
  tag when a hook or a rule declines it at every push address of origin, so the
  release can run again.
- `make api-diff`, the check for a breaking change in CI and the annotations of
  CI handle a base without a `go.mod`, a long list of commits and a file name
  with a comma.

## [v0.2.0] - 2026-12-28

### ⚠ BREAKING CHANGES

- The repository `ocpp-gateway` is now `ocppgateway`. The module path is
  `github.com/evcorehq/ocppgateway`. The package names do not change. The
  version v0.1.0 keeps the old path.
- The command, its container image and its systemd unit keep the name
  `ocpp-gateway`.
- The gateway needs no database. The queue to the core runs on Redis or Valkey,
  through [ocppqueue](https://github.com/evcorehq/ocppqueue). `OCPP_QUEUE_URL`
  is required and takes `redis://`, `rediss://` or `unix://`.
  `OCPP_DATABASE_URL` and `Settings.DatabaseURL` are gone. This version needs a
  core that uses the same queue.
- Packages `queue`, `queue/memory`, `queue/postgres` and `queue/queuetest` are
  gone. Use `ocppqueue`.
- `relay.New` takes an `ocppqueue.Queue`.
- `telemetry.NewQueryTracer` and `telemetry.ObservePool` are gone: the gateway
  sends no SQL.

### Features

- The relay counts the frames that the core is not done with by itself: each
  Frame has a number, and the core answers it with FrameHandled. The limits of
  ADR 0030 section 2 stay the same.
- Each message to the core carries the boot id of the node, and the core answers
  to that run of the node only. A node that starts again never gets a message
  for a socket that is gone.
- `LoadSettings` refuses an `OCPP_GATEWAY_ID` that is not valid UTF-8, because
  the queue can't carry it.
- A station that sends an `Authorization` header that is not valid UTF-8 gets
  503 at once.

### Documentation

- Each package has a README with its overview, its examples if it has any, and an
  index. `make readmes` writes them from the Go doc comments, and CI checks
  them.
- New examples for `telemetry`.

### Build System

- The gateway uses `github.com/evcorehq/ocppws`, the new name of
  `github.com/evcorehq/ocppj-ws`.
- Dependabot looks for new versions on the first day of every other month, at
  00:00 UTC, and no longer every Monday.

## [v0.1.0] - 2026-12-26

The first release. The API can change in any version before v1.0.0.

### ⚠ BREAKING CHANGES

- `relay.Options.OnError` is gone. Set `relay.Options.Logger`: the relay logs
  each problem with the trace of its message.
- `Settings.TLSConfig` takes a logger, for the certificates that it reads while
  the gateway runs.
- The queue names a station by its operator and its identity. Both ends must use
  the new `queue.StationID` for `Message.StationID`, `LockStation` and
  `Backlog`.

### Features

- One gateway can serve several operators (ADR 0040 of `evcorehq/ocpp`). With
  `OCPP_STATION_DOMAIN`, the subdomain that a station connects to is the slug of
  its operator. Without it, every station belongs to the operator `default`.
- `OCPP_TLS_CERT_DIR` names a folder with a certificate for each host name. The
  gateway reads a new or changed certificate without a restart.
- Traces and log lines of a station name its operator.
- The gateway records its traces, metrics and logs with OpenTelemetry and
  sends them to the OTLP/HTTP collector of `OCPP_TELEMETRY_ENDPOINT` (ADR 0037
  of `evcorehq/ocpp`). It logs each station that connects, is refused or
  closes. Each log line of a message has its `trace_id`, also without a
  collector.
- Add package `telemetry`, which sets up OpenTelemetry for the gateway and the
  core, and package `traceparent`, which carries the trace of a message in the
  gateway contract.
- `relay.Options` takes `Logger`, `TracerProvider` and `MeterProvider`.
- `Settings.TLSConfig` follows the OCPP 1.6 Security Whitepaper through
  `ocppsecurity.ServerConfig`: its cipher suites, an RSA and an ECDSA
  certificate in one file, and its rules for the certificates. A certificate
  without a commonName is refused. One without an organizationName is
  accepted.
- `Settings.TLSConfig` checks `OCPP_STATION_CA_FILE` with
  `ocppsecurity.StationAuthorities`: each certificate in it must be a CA with
  a strong key.
- Add the `ocpp-gateway` program: it reads the gateway settings, serves the
  station listener (plain or TLS) and stops cleanly on SIGINT or SIGTERM.
  Stations connect on
  `:9000` by default, so the gateway and the core API (`:8080`) can run on
  one host.
- The program now relays the stations on the PostgreSQL queue. It waits
  for the queue tables, which the core creates, and opens the station
  listener only after its first heartbeat. On stop it closes every socket
  with 1001 and publishes Closed, within 10 seconds. It refuses
  `OCPP_QUEUE_URL` until the NATS and Kafka backends exist.
- Add `LoadSettings` and `Settings`: the gateway settings from environment
  variables, with every problem reported at once.
- Add `Settings.TLSConfig`: TLS 1.2 or later, and station client
  certificates checked against the station CA bundle.
- Add the `OCPP_GATEWAY_ID` setting: the name of this gateway node on the
  queue (default: the host name).
- Add package `queue`, the port that carries the gateway contract between
  the gateway and the core, as ADR 0030 of `evcorehq/ocpp` sets it: a `Core`
  end and a `Gateway` end, order per station in both directions, one
  consumer per station at a time, at least once with a sequence number per
  message, `Core.LockStation` for the Command API, node heartbeats with a
  boot id, and `Gateway.Backlog`. It replaces the M0 `ocppgateway.Queue`
  and `ocppgateway.Message`, which are removed. No release had them.
- Add package `queue/memory`, an in-memory backend, and package
  `queue/queuetest`, the checks every backend must pass.
- Add package `queue/postgres`, the PostgreSQL backend: tables
  `queue_message` and `queue_node`, created by its migrations
  (`postgres.Migrations`, version table `migration_queue`). One consumer per
  station through transaction advisory locks; Receive polls every 100 ms.
- Add a Dockerfile for a static image on distroless.
- Add package `relay`, the station side of the gateway contract. For each
  WebSocket upgrade it gives the socket a new connection id (a UUID version
  7), publishes Connect with the handshake facts and waits up to 10 seconds
  for ConnectResult; then it completes the upgrade, refuses it with the
  status of the core, or refuses it with 503. It moves each text frame to
  the core (Frame) and back (Send) unread, closes a socket on Close,
  publishes Closed with the close code, and drains on stop with 1001
  Going Away (ADR 0030 in evcorehq/ocpp).
- The relay keeps a station's socket while the core is away, and holds its
  frames in memory, in order, while the queue is down. It closes the socket
  with 1011 "core unavailable" when the station's waiting frames reach
  30 seconds, 16 frames or 2 MiB. It beats for the node every 10 seconds
  with a new boot id per process, and closes every socket after 20 seconds
  without a beat, before the core closes their links at 30. It writes a
  Send that the queue delivers twice only once. Every message to the core
  carries the gateway node and the agreed subprotocol, and a Frame its
  receive time (ADR 0030 sections 2 to 7).

### Build System

- Add bats tests of the release scripts (`scripts/*.bats`, from the shared
  template), the `make test-scripts` target and the CI job "Script tests",
  which the required checks now include.
- Adopt the testing policy in [docs/testing.md](docs/testing.md): each test
  file has one level (unit, functional, integration or end-to-end) set by its
  name and build constraint. CI runs every level once under `-race`, holds
  each package to 70% coverage (`cmd/*` to 50%) and checks the level of each
  test file. New `make` targets: `check`, `test-unit`, `test-functional`,
  `test-integration`, `test-coverage-html`, `lint-levels`. `make test-all`,
  `make test-postgres`, the `postgres` CI job and the `race`, `fuzz`, `bench`
  and `postgres` build tags are gone.
  ([#8](https://github.com/evcorehq/ocpp-gateway/pull/8))
- Add the shared tooling of the evcore Go repositories: CI (lint, tests with
  the race detector, API diff), Makefile, release script, docs layout,
  AGENTS.md and the license files.
- Rename the PostgreSQL test setting `DATABASE_URL` to
  `OCPP_DATABASE_URL` in the Makefile and CI, the name the other evcore
  repositories use.
- Dependabot also checks the base images in the `Dockerfile` every Monday at
  12:00 UTC.
- Restore the Dependency Review workflow: it checks the dependencies a pull
  request adds or changes, now that the dependency graph is on.
- `scripts/annotate-go-diagnostics.sh` also works with bash 3.2, the version of
  macOS. Its tests failed there, so `scripts/release.sh` stopped before the tag.
  ([#21](https://github.com/evcorehq/ocpp-gateway/pull/21))
