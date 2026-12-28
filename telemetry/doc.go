// Package telemetry sets up OpenTelemetry for the programs of the engine: the
// gateway and the core. It sends their traces, metrics and logs to one
// OTLP/HTTP collector ([ADR 0037] of github.com/evcorehq/ocpp).
//
// A program calls [Start] once and gives the providers of the [Telemetry] to
// the packages that record: they use only the OpenTelemetry API. It stops with
// [Telemetry.Shutdown].
//
// # Without a collector
//
// With no endpoint nothing is sent and no metric is kept. Spans still get their
// ids, so the log lines of one message have one trace_id in the logs of both
// programs.
//
// # With a collector
//
// The endpoint is the base URL, for example http://localhost:4318. The package
// adds /v1/traces, /v1/metrics and /v1/logs. Data goes out in the background,
// and a collector that is away never slows the program: what does not fit in
// the buffer is dropped, and the program logs a warning at most once a minute.
//
// Every trace is recorded. Only its end shows whether it failed, so sampling
// belongs in the collector, and so does the login to a commercial backend. The
// environment variables OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_EXPORTER_OTLP_HEADERS
// and OTEL_TRACES_SAMPLER have no effect.
//
// # What must not go into telemetry
//
// Passwords, tokens, keys, certificates and personal data. The gateway records
// no frame. The core records a payload only when its operator asks for it, with
// the secrets hidden.
//
// [ADR 0037]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0037-opentelemetry.md
package telemetry
