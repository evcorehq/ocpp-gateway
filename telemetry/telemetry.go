package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// shutdownTimeout bounds how long Shutdown waits for the last data to reach
// the collector.
const shutdownTimeout = 1500 * time.Millisecond

// The paths of the three signals under the endpoint (OTLP specification,
// "OTLP/HTTP Request").
const (
	tracesPath  = "v1/traces"
	metricsPath = "v1/metrics"
	logsPath    = "v1/logs"
)

// Config says who the program is and where its telemetry goes.
type Config struct {
	// Endpoint is the base URL of the OTLP/HTTP collector. Nil: nothing is
	// sent.
	Endpoint *url.URL
	// LogOutput takes the log as JSON, one line for each record. The program
	// gives it os.Stderr.
	LogOutput io.Writer
	// Service is the name of the program, for example "ocpp-gateway".
	Service string
	// Version is the version of the program.
	Version string
	// Instance tells this instance of the program from the others. Empty: the
	// telemetry names none.
	Instance string
	// LogLevel is the lowest level that is logged, on LogOutput and to the
	// collector.
	LogLevel slog.Level
}

// Telemetry holds the providers of one program. [Start] makes it.
type Telemetry struct {
	logger  *slog.Logger
	tracers trace.TracerProvider
	meters  metric.MeterProvider
	stops   []func(context.Context) error
}

// Start sets up the logs, the traces and the metrics of the program. It does
// not wait for the collector, so a collector that is away gives no error. It
// returns an error when Endpoint is not a URL that OTLP can use.
//
// Start also takes the errors of the OpenTelemetry SDK, which are global to
// the process, and logs them on LogOutput. So call it once in a program.
func Start(ctx context.Context, config Config) (*Telemetry, error) {
	local := withTraceIDs(slog.NewJSONHandler(
		config.LogOutput, &slog.HandlerOptions{
			AddSource:   false,
			Level:       config.LogLevel,
			ReplaceAttr: nil,
		},
	))

	// Only the local log: an error of the log exporter must not make another
	// record for that exporter.
	otel.SetErrorHandler(newFaultLog(slog.New(local)))

	who := identity(config)

	if config.Endpoint == nil {
		tracers := sdktrace.NewTracerProvider(
			sdktrace.WithSampler(sdktrace.AlwaysSample()),
			sdktrace.WithResource(who),
		)

		return &Telemetry{
			logger:  slog.New(local),
			tracers: tracers,
			meters:  metricnoop.NewMeterProvider(),
			stops:   nil,
		}, nil
	}

	return export(ctx, config, local, who)
}

// Logger returns the logger of the program. A record that is logged with the
// context of a span carries its trace_id and span_id.
func (t *Telemetry) Logger() *slog.Logger { return t.logger }

// TracerProvider returns the provider of the traces.
//
//nolint:ireturn // The OpenTelemetry API is made of interfaces.
func (t *Telemetry) TracerProvider() trace.TracerProvider { return t.tracers }

// MeterProvider returns the provider of the metrics.
//
//nolint:ireturn // The OpenTelemetry API is made of interfaces.
func (t *Telemetry) MeterProvider() metric.MeterProvider { return t.meters }

// Shutdown sends what is still in the buffers, for at most 1.5 seconds, and
// ends the telemetry. It works also when ctx has ended. It returns an error
// when the collector did not take everything.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), shutdownTimeout,
	)
	defer cancel()

	// All at once: a collector that is away uses up the whole time.
	errs := make([]error, len(t.stops))

	var waits sync.WaitGroup

	for index, stop := range t.stops {
		waits.Go(func() { errs[index] = stop(ctx) })
	}

	waits.Wait()

	err := errors.Join(errs...)
	if err != nil {
		return fmt.Errorf("telemetry: shutdown: %w", err)
	}

	return nil
}

// identity returns the resource that every span, metric and log record of the
// program names.
func identity(config Config) *resource.Resource {
	attributes := []attribute.KeyValue{
		attribute.String("service.name", config.Service),
		attribute.String("service.version", config.Version),
	}

	if config.Instance != "" {
		attributes = append(attributes,
			attribute.String("service.instance.id", config.Instance))
	}

	return resource.NewSchemaless(attributes...)
}

// export returns the telemetry of a program that has a collector.
func export(
	ctx context.Context,
	config Config,
	local slog.Handler,
	who *resource.Resource,
) (*Telemetry, error) {
	tracers, err := exportTraces(ctx, config.Endpoint, who)
	if err != nil {
		return nil, err
	}

	meters, err := exportMetrics(ctx, config.Endpoint, who)
	if err != nil {
		return nil, errors.Join(err, tracers.Shutdown(ctx))
	}

	loggers, err := exportLogs(ctx, config.Endpoint, who)
	if err != nil {
		return nil, errors.Join(
			err, tracers.Shutdown(ctx), meters.Shutdown(ctx),
		)
	}

	remote := atLeast(config.LogLevel, otelslog.NewHandler(
		config.Service, otelslog.WithLoggerProvider(loggers),
	))

	return &Telemetry{
		logger:  slog.New(slog.NewMultiHandler(local, remote)),
		tracers: tracers,
		meters:  meters,
		stops: []func(context.Context) error{
			tracers.Shutdown, meters.Shutdown, loggers.Shutdown,
		},
	}, nil
}

// exportTraces returns a provider that sends every span to endpoint. The empty
// headers replace the ones of OTEL_EXPORTER_OTLP_HEADERS, and the sampler the
// one of OTEL_TRACES_SAMPLER.
func exportTraces(
	ctx context.Context,
	endpoint *url.URL,
	who *resource.Resource,
) (*sdktrace.TracerProvider, error) {
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(endpoint.JoinPath(tracesPath).String()),
		otlptracehttp.WithHeaders(map[string]string{}),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: traces: %w", err)
	}

	return sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(who),
	), nil
}

// exportMetrics returns a provider that sends the metrics to endpoint, with
// those of the Go runtime.
func exportMetrics(
	ctx context.Context,
	endpoint *url.URL,
	who *resource.Resource,
) (*sdkmetric.MeterProvider, error) {
	exporter, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpointURL(
			endpoint.JoinPath(metricsPath).String(),
		),
		otlpmetrichttp.WithHeaders(map[string]string{}),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: metrics: %w", err)
	}

	meters := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter)),
		sdkmetric.WithResource(who),
	)

	err = runtime.Start(runtime.WithMeterProvider(meters))
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("telemetry: Go runtime metrics: %w", err),
			meters.Shutdown(ctx),
		)
	}

	return meters, nil
}

// exportLogs returns a provider that sends the log records to endpoint.
func exportLogs(
	ctx context.Context,
	endpoint *url.URL,
	who *resource.Resource,
) (*sdklog.LoggerProvider, error) {
	exporter, err := otlploghttp.New(ctx,
		otlploghttp.WithEndpointURL(endpoint.JoinPath(logsPath).String()),
		otlploghttp.WithHeaders(map[string]string{}),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: logs: %w", err)
	}

	return sdklog.NewLoggerProvider(
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
		sdklog.WithResource(who),
	), nil
}
