// Command ocpp-gateway is the OCPP-J gateway program. It holds the WebSocket
// connections of the charging stations and moves their text frames to the core
// through the queue, unread ([ADR 0030] of github.com/evcorehq/ocpp).
//
// It reads its settings from environment variables; package ocppgateway lists
// them. The queue runs on the server of OCPP_QUEUE_URL, Redis or Valkey. The
// gateway uses no database.
//
// On start the gateway beats on the queue and opens the station listener only
// after the first beat, so a station never connects to a node that cannot reach
// the queue. On SIGINT or SIGTERM it stops taking stations, closes every socket
// with 1001 Going Away, publishes Closed for each, and exits within 10 seconds,
// also when the queue server or the telemetry collector does not answer.
//
// [ADR 0030]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0030-gateway-link-recovery-and-contract.md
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

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppgateway/relay"
	"github.com/evcorehq/ocppgateway/telemetry"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/driver"
)

// resultBuffer holds the one result of a goroutine, so it never blocks
// when nobody reads it.
const resultBuffer = 1

// defaultReadLimit keeps the frame size limit of ocppws, 1 MiB.
const defaultReadLimit = 0

// serviceName names the program in its telemetry.
const serviceName = "ocpp-gateway"

// unknownVersion is the version of a program built without build information.
const unknownVersion = "unknown"

// logError is the log attribute of an error.
const logError = "error"

// queueOpener opens the queue at address. Tests pass an in-memory queue.
type queueOpener func(
	ctx context.Context, address string,
) (ocppqueue.Queue, error)

// Exit codes of the program.
const (
	exitOK       = 0
	exitFailure  = 1
	exitSettings = 2
)

// shutdownTimeout bounds the stop: the listener's open requests and the
// drain of the sockets (ADR 0030 section 8). A station has 5 seconds to answer
// the close. The queue can then take 2 seconds to close and the telemetry 1.5
// seconds, so the program stops within 10 seconds. readHeaderTimeout bounds how
// long a station may take to send the HTTP headers of its WebSocket handshake.
// The station server sets no ReadTimeout or WriteTimeout: they would put a
// deadline on the connection and cut long-lived WebSockets. net/http clears the
// read deadline once the headers are read. idleTimeout bounds how long a
// connection stays open between two HTTP requests. It does not reach a
// WebSocket.
//
// maxHeaderBytes bounds the headers of a handshake. The gateway passes the
// Authorization header to the core through the queue, and a password has at
// most 64 characters (OCPP 2.1 Part 2, A00.FR.205).
const (
	shutdownTimeout   = 6 * time.Second
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 10 * time.Second
	maxHeaderBytes    = 16 << 10
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	code := run(ctx, os.Getenv, os.Stderr, nil, driver.Open)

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

// stopTelemetry sends the last telemetry, for at most 1.5 seconds.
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

	queue, err := open(ctx, settings.QueueURL.String())
	if err != nil {
		logger.Error("open the queue", logError, err)

		return exitFailure
	}

	defer func() {
		closeErr := queue.Close()
		if closeErr != nil {
			logger.Warn("close the queue", logError, closeErr)
		}
	}()

	err = serve(ctx, settings, record, ready, queue)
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
	queue ocppqueue.Queue,
) error {
	logger := record.Logger()

	tlsConfig, err := settings.TLSConfig(logger)
	if err != nil {
		return fmt.Errorf("station TLS: %w", err)
	}

	stations := relay.New(queue, settings.GatewayID, relay.Options{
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
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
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

		// Run reports its problems through the logger and returns nil.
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
