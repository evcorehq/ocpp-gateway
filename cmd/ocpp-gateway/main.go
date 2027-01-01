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
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppgateway/server"
	"github.com/evcorehq/ocppgateway/telemetry"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/driver"
)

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

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	code := run(ctx, os.Getenv, os.Stderr, nil, driver.Open)

	stop()
	os.Exit(code)
}

// run starts the gateway and blocks until ctx ends. It returns the process
// exit code. ready, when not nil, gets the address of each listener once the
// gateway accepts connections. open opens the queue.
func run(
	ctx context.Context,
	getenv func(string) string,
	stderr io.Writer,
	ready func(net.Addr),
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
	ready func(net.Addr),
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

	err = server.Serve(ctx, queue, settings, server.Options{
		Logger:         logger,
		TracerProvider: record.TracerProvider(),
		MeterProvider:  record.MeterProvider(),
		Listening:      ready,
	})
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
