# Contributing

Thanks for your interest in improving `ocppgateway`.

## Quick start

- Install the prerequisites listed in [AGENTS.md](AGENTS.md).
- Run formatting and quality checks before opening a PR:
  - `make format`
  - `make lint`
  - `make lint-md` (when you change a Markdown file)
  - `make test`

### Lint configuration

`golangci.yml` is shared with the other Go repositories of the engine and
the OCPP libraries: it enables every linter (`default: all`) and every
revive rule. Only the module lists in the `depguard` and `wrapcheck`
settings, the `exhaustruct` type list and the exclusions for the layout of
each repository differ. Change a rule in every repository in the same way.
Fix a finding instead of excluding it; add a
`//nolint:<linter> // <reason>` comment only where the spec or the layout of
the code needs it, and give the reason.

## What to include in PRs

### OCPP compliance changes

When you change how the code follows an OCPP rule, include:

- The spec section, table, requirement id or errata item, or a short
  excerpt.
- The message on the wire that shows the problem, if there is one.
- A minimal failing test that shows the old behavior.
- Updated tests that prove the new behavior.

### New public API

- Add tests for every exported name, and an `Example` that shows a caller
  how to start.
- Follow the constructor and validation pattern: `New*` returns
  `(T, error)`.

### Tests

Follow [docs/testing.md](docs/testing.md). A change adds the tests that
its section 3 asks for, in the same pull request, in a file of the right
level. Run `make check` before you push; `make test-fuzz` and
`make test-bench` when you touch a parser or a named hot path.

Integration tests (`*_integration_test.go`) run on a Redis server, which
Testcontainers starts, so they need Docker and no server of your own.

## API changes

The "Checks" job of CI compares the exported API of every pull request with its
base commit. An incompatible change fails the job, unless a commit of the pull
request declares it breaking, in the Conventional Commits form (`type!:` in the
subject or a `BREAKING CHANGE:` footer). The module path stays
`github.com/evcorehq/ocppgateway` in every v0 and v1 release, also after a
breaking change before v1.0.0. From v2.0.0 on, Go needs the major version of the
release at the end of the path: `github.com/evcorehq/ocppgateway/v2` for v2,
`github.com/evcorehq/ocppgateway/v3` for v3.

- `make api-diff` compares your working tree with `origin/main`
  (set `API_BASE` to compare with another git ref).
- `make release-check` compares a clean tree with the latest release tag and
  suggests the next version.

Name every incompatible change in the pull request description.

## Contributor License Agreement

By opening a pull request you accept the
[Contributor License Agreement](CLA.md). It assigns the copyright of your
contribution to Alexis Sánchez, the copyright holder, so that the project can
stay under one license holder and be relicensed in the future.

## Pull requests

- Keep PRs focused and small.
- Prefer atomic tests (one behavior per test function).
- Add a line to the `Unreleased` section of `CHANGELOG.md` for every change,
  under the heading that fits: `⚠ BREAKING CHANGES`, `Features`,
  `Bug Fixes`, `Documentation` or `Build System` (the Conventional Changelog
  groups).

## Releasing

Only the maintainer releases, from a machine with GPG set up, because every
tag is signed and annotated.

1. Move the `Unreleased` lines of `CHANGELOG.md` to a new section for the
   version, on a branch named `release/vX.Y.Z`. A push to that branch starts
   the Full tests workflow. Open a pull request, and merge it when CI and
   Full tests pass.
2. Run `make release-check` on `main` and check the suggested version.
3. Run `scripts/release.sh vX.Y.Z` on an up-to-date `main`. The script checks
   the tree, finds the `CHANGELOG.md` section of the version, and checks that
   Full tests passed for the same files. It then runs `make check`, creates the
   signed tag, pushes it and publishes the GitHub release with that section as
   notes. If another change went into `main` after the release branch, run
   Full tests on `main` first: `gh workflow run full-tests.yml --ref main`.

The Release workflow checks that a pushed `v*` tag is annotated and that
`git tag -v` accepts its signature, using the GPG keys of the maintainer's
GitHub account (`https://github.com/aasanchez.gpg`). It then creates the
GitHub release from `CHANGELOG.md` if the script did not.

## Code of Conduct

This project follows [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
