# Changelog

All notable changes to this project are listed in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
with the section names of Conventional Changelog. The project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Features

- Add the `ocpp-gateway` program: it reads the gateway settings, serves the
  station listener (plain or TLS) and stops cleanly on SIGINT or SIGTERM.
  In M0 the listener answers 503 to every request. Stations connect on
  `:9000` by default, so the gateway and the core API (`:8080`) can run on
  one host.
- Add `LoadSettings` and `Settings`: the gateway settings from environment
  variables, with every problem reported at once.
- Add `Settings.TLSConfig`: TLS 1.2 or later, and station client
  certificates checked against the station CA bundle.
- Add the `Queue` port and its `Message`: the gateway contract on a queue,
  keyed by station identity. A queue is bound to one gateway node, named by
  the new `OCPP_GATEWAY_ID` setting (default: the host name).
- Add a Dockerfile for a static image on distroless.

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
