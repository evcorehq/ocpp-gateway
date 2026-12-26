// Command ocpp-gateway is the OCPP-J gateway program. It holds the WebSocket
// connections of the charging stations and moves their text frames to the
// core through the queue, unread (ADR 0030 of github.com/evcorehq/ocpp).
//
// It reads its settings from environment variables; package ocppgateway
// lists them. The queue runs in PostgreSQL, on the database of
// OCPP_DATABASE_URL. The core creates the queue tables with its migrations;
// the gateway waits for them.
//
// On start the gateway beats on the queue and opens the station listener
// only after the first beat, so a station never connects to a node that
// cannot reach the queue. On SIGINT or SIGTERM it stops taking stations,
// closes every socket with 1001 Going Away, publishes Closed for each, and
// exits within 10 seconds. With a telemetry collector that does not answer,
// it takes up to 3 seconds more to send the last data.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/postgres"
	"github.com/evcorehq/ocpp-gateway/relay"
	"github.com/evcorehq/ocpp-gateway/telemetry"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// resultBuffer holds the one result of a goroutine, so it never blocks
// when nobody reads it.
const resultBuffer = 1

// maxDatabaseConns bounds the PostgreSQL connections of the gateway. Every
// open socket has a publisher, and a burst of frames from many stations
// would otherwise open a connection each. Beyond the bound, calls wait for
// a free connection.
const maxDatabaseConns = 16

// defaultReadLimit keeps the frame size limit of ocppj-ws, 1 MiB.
const defaultReadLimit = 0

// serviceName names the program in its telemetry.
const serviceName = "ocpp-gateway"

// unknownVersion is the version of a program built without build information.
const unknownVersion = "unknown"

// logError is the log attribute of an error.
const logError = "error"

// errQueueNotSupported is returned for an OCPP_QUEUE_URL. Only the
// PostgreSQL queue exists so far.
var errQueueNotSupported = errors.New(
	"is not supported yet; leave it empty to run the queue in PostgreSQL",
)

// queueOpener opens the gateway end of the queue. closeEnd releases what
// the end holds. Tests pass an in-memory queue.
type queueOpener func(
	settings ocppgateway.Settings,
	record *telemetry.Telemetry,
) (end queue.Gateway, closeEnd func() error, err error)

// Exit codes of the program.
const (
	exitOK       = 0
	exitFailure  = 1
	exitSettings = 2
)

// shutdownTimeout bounds the stop: the listener's open requests and the
// drain of the sockets (ADR 0030 section 8). readHeaderTimeout bounds how
// long a station may take to send the HTTP headers of its WebSocket
// handshake. The station server sets no ReadTimeout, WriteTimeout or
// IdleTimeout: they would put a deadline on the connection and cut
// long-lived WebSockets. net/http clears the read deadline once the
// headers are read.
const (
	shutdownTimeout   = 10 * time.Second
	readHeaderTimeout = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	code := run(ctx, os.Getenv, os.Stderr, nil, openPostgres)

	stop()
	os.Exit(code)
}

// run starts the gateway and blocks until ctx ends. It returns the process
// exit code. ready, when not nil, receives the listener address once the
// gateway accepts connections. open opens the queue.
func run(
	ctx context.Context,
	getenv func(string) string,
	stderr io.Writer,
	ready chan<- net.Addr,
	open queueOpener,
) int {
	settings, err := ocppgateway.LoadSettings(getenv)

	record, startErr := telemetry.Start(ctx, telemetry.Config{
		Endpoint:  settings.TelemetryEndpoint,
		LogOutput: stderr,
		Service:   serviceName,
		Version:   version(),
		Instance:  settings.GatewayID,
		LogLevel:  settings.LogLevel,
	})
	if startErr != nil {
		_, _ = fmt.Fprintln(stderr, startErr)

		return exitFailure
	}

	defer stopTelemetry(ctx, record)

	if err != nil {
		record.Logger().Error("settings", logError, err)

		return exitSettings
	}

	return relayStations(ctx, settings, record, ready, open)
}

// stopTelemetry sends the last telemetry, for at most 3 seconds.
func stopTelemetry(ctx context.Context, record *telemetry.Telemetry) {
	err := record.Shutdown(ctx)
	if err != nil {
		record.Logger().Warn("stop the telemetry", logError, err)
	}
}

// relayStations opens the queue and serves the stations until ctx ends. It
// returns the process exit code.
func relayStations(
	ctx context.Context,
	settings ocppgateway.Settings,
	record *telemetry.Telemetry,
	ready chan<- net.Addr,
	open queueOpener,
) int {
	logger := record.Logger()

	if settings.QueueURL != nil {
		logger.Error("settings", logError, fmt.Errorf("%s: scheme %s %w",
			ocppgateway.EnvQueueURL, settings.QueueURL.Scheme,
			errQueueNotSupported))

		return exitSettings
	}

	end, closeEnd, err := open(settings, record)
	if err != nil {
		logger.Error("open the queue", logError, err)

		return exitFailure
	}

	defer func() {
		closeErr := closeEnd()
		if closeErr != nil {
			logger.Warn("close the queue", logError, closeErr)
		}
	}()

	err = serve(ctx, settings, record, ready, end)
	if err != nil {
		logger.Error("gateway stopped", logError, err)

		return exitFailure
	}

	logger.Info("gateway stopped")

	return exitOK
}

// version returns the version of the module the program was built from.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" {
		return unknownVersion
	}

	return info.Main.Version
}

// openPostgres opens the gateway end of the PostgreSQL queue on the
// database of settings, with the pgx driver. record gets every query.
//
//nolint:ireturn // The queue port is an interface.
func openPostgres(
	settings ocppgateway.Settings,
	record *telemetry.Telemetry,
) (queue.Gateway, func() error, error) {
	config, err := pgx.ParseConfig(settings.DatabaseURL.String())
	if err != nil {
		return nil, nil, fmt.Errorf("database URL: %w", err)
	}

	config.Tracer, err = telemetry.NewQueryTracer(
		record.TracerProvider(), record.MeterProvider(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("trace the queries: %w", err)
	}

	database := stdlib.OpenDB(*config)
	database.SetMaxOpenConns(maxDatabaseConns)

	err = telemetry.ObservePool(record.MeterProvider(), database)
	if err != nil {
		return nil, nil, errors.Join(err, database.Close())
	}

	end, err := postgres.NewGateway(database, settings.GatewayID)
	if err != nil {
		return nil, nil, errors.Join(err, database.Close())
	}

	return end, database.Close, nil
}

// stationServer is the part of *http.Server that the gateway uses. Tests
// replace it to reach the error paths of a real server.
type stationServer interface {
	Serve(listener net.Listener) error
	Shutdown(ctx context.Context) error
}

// drainer is the part of *relay.Relay that the stop uses.
type drainer interface {
	Drain(ctx context.Context) error
}

// serve runs the relay and, once it is ready, the station listener, until
// ctx ends.
func serve(
	ctx context.Context,
	settings ocppgateway.Settings,
	record *telemetry.Telemetry,
	ready chan<- net.Addr,
	end queue.Gateway,
) error {
	logger := record.Logger()

	tlsConfig, err := settings.TLSConfig(logger)
	if err != nil {
		return fmt.Errorf("station TLS: %w", err)
	}

	stations := relay.New(end, settings.GatewayID, relay.Options{
		Logger:         logger,
		TracerProvider: record.TracerProvider(),
		MeterProvider:  record.MeterProvider(),
		StationDomain:  settings.StationDomain,
		ConnectTimeout: relay.DefaultConnectTimeout,
		ReadLimit:      defaultReadLimit,
	})

	stopRelay := runRelay(ctx, stations)
	defer stopRelay()

	logger.Info("waiting for the queue", "gateway_id", settings.GatewayID)

	select {
	case <-stations.Ready():
	case <-ctx.Done():
		return nil
	}

	listener, err := listen(ctx, settings.StationListenAddress, tlsConfig)
	if err != nil {
		return err
	}

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Handler:           stations,
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	logger.Info("gateway listening",
		"address", listener.Addr().String(), "tls", tlsConfig != nil)

	return runServer(ctx, server, stations, listener, ready)
}

// runRelay runs the relay in a goroutine and returns the function that
// stops it and waits for it. The relay runs on after ctx ends, until the
// drain is over: the Closed of each socket goes out on the queue then.
func runRelay(ctx context.Context, stations *relay.Relay) func() {
	runCtx, stopRelay := context.WithCancel(context.WithoutCancel(ctx))
	relayDone := make(chan struct{})

	go func() {
		defer close(relayDone)

		// Run reports its problems through OnError and returns nil.
		_ = stations.Run(runCtx)
	}()

	return func() {
		stopRelay()
		<-relayDone
	}
}

// listen opens the station listener on address, with TLS when tlsConfig
// is not nil.
func listen(
	ctx context.Context, address string, tlsConfig *tls.Config,
) (net.Listener, error) {
	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for stations: %w", err)
	}

	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
	}

	return listener, nil
}

// runServer serves the stations on listener until ctx ends or the server
// fails, then stops the server and drains the sockets.
func runServer(
	ctx context.Context,
	server stationServer,
	stations drainer,
	listener net.Listener,
	ready chan<- net.Addr,
) error {
	served := make(chan error, resultBuffer)

	go func() { served <- server.Serve(listener) }()

	if ready != nil {
		ready <- listener.Addr()
	}

	select {
	case err := <-served:
		return fmt.Errorf("serve stations: %w", err)
	case <-ctx.Done():
		return shutdown(ctx, server, stations, served)
	}
}

// shutdown stops the listener and drains the sockets, both within
// shutdownTimeout, then waits for the serve loop to end.
//
// Shutdown does not close or wait for hijacked connections, and every
// WebSocket is one. The drain closes them: each socket gets 1001 Going
// Away (RFC 6455 section 7.4.1) and the core gets Closed. The two run at
// once, because Shutdown waits for the upgrades that still wait for their
// ConnectResult, and the drain is what ends that wait.
func shutdown(
	ctx context.Context,
	server stationServer,
	stations drainer,
	served <-chan error,
) error {
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), shutdownTimeout,
	)
	defer cancel()

	drained := make(chan error, resultBuffer)

	go func() { drained <- stations.Drain(shutdownCtx) }()

	var errs []error

	err := server.Shutdown(shutdownCtx)
	if err != nil {
		errs = append(errs, fmt.Errorf("stop station listener: %w", err))
	}

	err = <-drained
	if err != nil {
		errs = append(errs, fmt.Errorf("drain stations: %w", err))
	}

	if errs != nil {
		return errors.Join(errs...)
	}

	err = <-served
	if !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve stations: %w", err)
	}

	return nil
}
