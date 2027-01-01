# AGENTS.md

This file is for people and coding agents who change `ocpp-gateway`. It lists
the tools you need, the commands to run and the rules of the project.
[CONTRIBUTING.md](CONTRIBUTING.md) explains the pull request process.

## What this repository is

`ocpp-gateway` joins the station WebSockets to the OCPP core: it holds the
sockets and moves raw OCPP-J text through a queue, unread.

What belongs here:

- The program `cmd/ocpp-gateway`: it reads the gateway settings, opens the queue
  and runs the package `server`. It holds no logic of its own beyond that.
- Package `server`: the station listeners, with `relay` behind them. The core
  runs it in its own process in a small install (ADR 0049 of `evcorehq/ocpp`), so
  it knows the queue port only, and no driver.
- The root package `ocppgateway`: the gateway settings.
- Package `relay`: the station side of the gateway contract. It serves the
  sockets through ocppws and moves frames to and from the queue, unread.
- Draining: on stop, take no new station and close the sockets a few at a
  time.

Coverage: each package stays above the floor of docs/testing.md
(70%, `cmd/*` 50%).

What belongs to another piece. Do not add it here:

- The queue port and its drivers:
  [ocppqueue](https://github.com/evcorehq/ocppqueue).
- A database: the gateway has none.
- Serving the WebSocket, the station identity from the URL, ping, pong,
  compression and the size limit:
  [ocppws](https://github.com/evcorehq/ocppws).
- The gateway contract messages (Connect, ConnectResult, Frame, FrameHandled,
  Send, Closed, Close, NodeHeartbeat): [ocppapi](https://github.com/evcorehq/ocppapi).
- Parsing or validating an OCPP-J message:
  [ocpp16j](https://github.com/evcorehq/ocpp16j),
  [ocpp201j](https://github.com/evcorehq/ocpp201j),
  [ocpp21j](https://github.com/evcorehq/ocpp21j). The gateway never reads a
  frame (decision D3).
- Pending CALLs, timeouts, message order and "newest connection wins":
  [ocppcore](https://github.com/evcorehq/ocppcore).
- Whether a station may connect, the station registry and the choice of
  version engine: the core, [ocpp](https://github.com/evcorehq/ocpp).

## Terminology

The code uses the words of the OCPP spec. Reading the code should feel like
reading the spec.

| Spec term | Meaning |
| --- | --- |
| Charging station | The device that connects to the gateway (in OCPP 1.6: Charge Point) |
| Station identity | The last segment of the connection URL path (OCPP-J 3.1.1), percent-decoded |
| Connection URL | The `ws` or `wss` URL a station connects to (OCPP-J 3.1.1) |
| Subprotocol | The OCPP version the station offers in the WebSocket handshake (OCPP-J 3.1.2) |
| Frame | One WebSocket text frame that holds one OCPP-J message |
| Gateway contract | The messages between gateway and core: Connect, ConnectResult, Frame, FrameHandled, Send, Closed, Close and NodeHeartbeat |
| Queue port | The interface of `ocppqueue` that carries the gateway contract, keyed by operator and station identity |
| Security profile | The TLS and authentication level of a station connection (1.6 Security Whitepaper, 2.x Part 2) |

## Prerequisites

- Go 1.26 or later (the minimum in `go.mod`).
- `make` and `git`.
- For `make lint`: [golangci-lint](https://golangci-lint.run/) v2.15.0, the
  version CI pins. It runs staticcheck, so staticcheck needs no install of
  its own.
- For `make lint-md`: [Node.js](https://nodejs.org/), for `npx`. The target
  runs markdownlint-cli at the version that CI pins.
- For `make format`: [gci](https://github.com/daixiang0/gci),
  [gofumpt](https://github.com/mvdan/gofumpt),
  [golines](https://github.com/segmentio/golines) and
  [ripgrep](https://github.com/BurntSushi/ripgrep) (`rg`).
- For `make test-integration` and `make test-coverage`: Docker. The
  integration tests start a Redis server with Testcontainers
  (docs/testing.md section 5).

`make api-diff`, `make release-check`, `make test-coverage` and
`make lint-levels` download their tools with `go run`.

## Commands

The `Makefile` is the same in every Go repository of the engine.

| Command | What it does |
| --- | --- |
| `make build` | Compile every package, and every command under `./cmd` into `bin/` |
| `make test` | Coverage run of every level, then the fuzzers |
| `make check` | Lint, unit, functional and integration tests, and build: what CI checks |
| `make test-unit` | Unit tests only (`*_test.go`, `-tags=unit`) |
| `make test-functional` | Functional tests only (`*_functional_test.go`, `-tags=functional`) |
| `make test-integration` | Integration tests only (`*_integration_test.go`, `-tags=integration`), on a Redis server in Docker |
| `make test-race` | Every level with the race detector |
| `make test-coverage` | Every level under `-race`, each package held to its floor (70%, `cmd/*` 50%) |
| `make test-coverage-html` | The coverage report, in `reports/coverage.html` |
| `make test-example` | The `Example` functions |
| `make test-fuzz` | Each fuzz target for `FUZZ_TIME` (default 5s) |
| `make test-bench` | Benchmarks, saved to `reports/bench.txt` |
| `make test-scripts` | The bats tests of the shell scripts (`scripts/*.bats`). Needs bats 1.13.0 |
| `make lint` | golangci-lint, go vet (also with `GOARCH=386`) and the test-levels check. It fails on any finding |
| `make lint-levels` | The test-levels check alone (docs/testing.md section 4) |
| `make lint-md` | markdownlint on every Markdown file. It fails on any finding |
| `make readmes` | Write the README of each package inside the module from its Go comments and examples |
| `make lint-readmes` | Check that those READMEs are up to date |
| `make format` | Format the code |
| `make api-diff` | Exported API changes compared with `origin/main` |
| `make release-check` | Exported API changes since the latest release, and the suggested next version |

## Rules

- **Stable rules are locked.** The check "Engine / Strictness" runs the rules of
  the OCPP spec in `strict/` of `ocpp-conformance` against the engine with this
  change. When a rule fails, correct the code. Never edit, skip or delete a
  stable rule, never change `strict/stable.lock`, and never run
  `scripts/strict.sh sign` or `remove`. If the rule looks wrong, stop and show
  the maintainer the text of the spec
  ([strict.md](https://github.com/evcorehq/ocpp-conformance/blob/main/docs/strict.md)).
- **Tests follow [docs/testing.md](docs/testing.md).** Each test file has
  one level, set by its name and build constraint; a change adds the tests
  its section 3 asks for.
- **Spec first.** Every OCPP rule cites its section, table, requirement id
  or errata item. When the code and the spec differ, the spec wins. The spec
  source is the repository `aasanchez/ocpp.md` (`OCPP16.md`, `OCPP201.md`,
  `OCPP21.md`).
- **Tie-breaker.** When the spec is not conclusive, follow EVerest
  (libocpp) and cite it.
- **Standard library first.** An outside module comes in only when the plan
  lists it. Add it to `depguard` in `golangci.yml` and to the "Dependencies"
  table of the README, with its reason. Logging is `log/slog`. Tests use
  `testing` only: no testify.
- **One way imports.** Pieces import from the low pieces up to the two
  programs. No piece imports `ocpp-gateway` or `evcorehq/ocpp`.
- **Domain code is pure.** Domain packages import only the OCPP primitive
  libraries. They know no SQL, no gRPC, no queue and no websocket. Stores,
  queues and APIs are ports, with adapters in their own sub-packages.
- **Report, do not decide.** A library returns errors. It never panics, logs
  or exits. Only a `main` package under `./cmd` logs and exits.
- **Minimal API.** Export only what a caller needs. Weigh every new exported
  name.
- **Definition of done.** A change updates the tests, examples, godoc,
  `doc.go`, README and a line under `Unreleased` in `CHANGELOG.md`, in the
  same pull request.
- **Package READMEs.** `make readmes` writes the README of every package
  below the module root. Change the package comment or the example, not the
  README.
- **Open points.** When the plan leaves a point open that changes an API,
  stored data or a certification result, write your reading as "Proposal"
  in the ADR or pull request. Do not settle it alone.
- **Generated code.** Files from sqlc or buf are generated: change the
  `.sql` or `.proto` source and generate them again. Do not edit them by
  hand. golangci-lint skips them.
- **Branches** follow [Conventional Branch](https://conventionalbranch.org/):
  `feature/`, `bugfix/`, `hotfix/`, `release/` or `chore/`, then a short
  description in lower case with hyphens.
- **Commits** follow [Conventional Commits](https://www.conventionalcommits.org/).
  Mark a breaking change with `type!:` or a `BREAKING CHANGE:` footer.
- **No AI attribution** in commits, pull requests, issues, reviews or code
  comments.
- **Plain language** (ISO 24495-1) in docs, godoc and error text: lead with
  the point, short sentences, active voice.
