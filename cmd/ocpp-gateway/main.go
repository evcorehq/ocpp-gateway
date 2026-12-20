// Command ocpp-gateway is the OCPP-J gateway program. It holds the WebSocket
// connections of the charging stations and moves their text frames to the
// core through a queue, unread.
//
// It reads its settings from environment variables; package ocppgateway
// lists them. It stops cleanly on SIGINT or SIGTERM.
//
// M0 skeleton: the station listener answers every request with 503 Service
// Unavailable. The WebSocket transport and the queue arrive in M1.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

// Exit codes of the program.
const (
	exitOK       = 0
	exitFailure  = 1
	exitSettings = 2
)

// shutdownTimeout bounds how long the listener waits for open requests on
// stop. readHeaderTimeout bounds how long a station may take to send the
// HTTP headers of its WebSocket handshake.
const (
	shutdownTimeout   = 10 * time.Second
	readHeaderTimeout = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	code := run(ctx, os.Getenv, os.Stderr, nil)

	stop()
	os.Exit(code)
}

// run starts the gateway and blocks until ctx ends. It returns the process
// exit code. ready, when not nil, receives the listener address once the
// gateway accepts connections.
func run(
	ctx context.Context,
	getenv func(string) string,
	stderr io.Writer,
	ready chan<- net.Addr,
) int {
	settings, err := ocppgateway.LoadSettings(getenv)

	//nolint:exhaustruct_v5 // The other fields keep the log/slog defaults.
	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{
		Level: settings.LogLevel,
	}))

	if err != nil {
		logger.Error("settings", "error", err)

		return exitSettings
	}

	err = serve(ctx, settings, logger, ready)
	if err != nil {
		logger.Error("gateway stopped", "error", err)

		return exitFailure
	}

	logger.Info("gateway stopped")

	return exitOK
}

// serve runs the station listener until ctx ends.
func serve(
	ctx context.Context,
	settings ocppgateway.Settings,
	logger *slog.Logger,
	ready chan<- net.Addr,
) error {
	tlsConfig, err := settings.TLSConfig()
	if err != nil {
		return fmt.Errorf("station TLS: %w", err)
	}

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(
		ctx, "tcp", settings.StationListenAddress,
	)
	if err != nil {
		return fmt.Errorf("listen for stations: %w", err)
	}

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Handler:           http.HandlerFunc(unavailable),
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	served := make(chan error)

	go func() { served <- listen(server, listener) }()

	logger.Info("gateway listening",
		"address", listener.Addr().String(), "tls", tlsConfig != nil)

	if ready != nil {
		ready <- listener.Addr()
	}

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
		return shutdown(ctx, server, served)
	}
}

// listen serves the stations on listener, over TLS when the server has a
// TLS configuration. It returns when the server stops.
func listen(server *http.Server, listener net.Listener) error {
	var err error

	if server.TLSConfig != nil {
		err = server.ServeTLS(listener, "", "")
	} else {
		err = server.Serve(listener)
	}

	return fmt.Errorf("serve stations: %w", err)
}

// shutdown stops the server and waits for its serve loop to end.
func shutdown(
	ctx context.Context, server *http.Server, served <-chan error,
) error {
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), shutdownTimeout,
	)
	defer cancel()

	err := server.Shutdown(shutdownCtx)
	if err != nil {
		return fmt.Errorf("stop station listener: %w", err)
	}

	err = <-served
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}

// unavailable answers every station request until the WebSocket transport
// arrives in M1.
func unavailable(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "ocpp-gateway: station transport not available yet",
		http.StatusServiceUnavailable)
}
