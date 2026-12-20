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
	"crypto/tls"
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

// servedBuffer holds the one result of the serve goroutine.
const servedBuffer = 1

// Exit codes of the program.
const (
	exitOK       = 0
	exitFailure  = 1
	exitSettings = 2
)

// shutdownTimeout bounds how long the listener waits for open requests on
// stop. readHeaderTimeout bounds how long a station may take to send the
// HTTP headers of its WebSocket handshake. The station server sets no
// ReadTimeout, WriteTimeout or IdleTimeout: they would put a deadline on
// the connection and cut long-lived WebSockets. net/http clears the read
// deadline once the headers are read.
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

// stationServer is the part of *http.Server that the gateway uses. Tests
// replace it to reach the error paths of a real server.
type stationServer interface {
	Serve(listener net.Listener) error
	Shutdown(ctx context.Context) error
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

	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
	}

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Handler:           http.HandlerFunc(unavailable),
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	logger.Info("gateway listening",
		"address", listener.Addr().String(), "tls", tlsConfig != nil)

	return runServer(ctx, server, listener, ready)
}

// runServer serves the stations on listener until ctx ends or the server
// fails, then stops the server.
func runServer(
	ctx context.Context,
	server stationServer,
	listener net.Listener,
	ready chan<- net.Addr,
) error {
	// Buffered, so the serve goroutine never blocks when nobody reads it,
	// for example after a failed shutdown.
	served := make(chan error, servedBuffer)

	go func() { served <- server.Serve(listener) }()

	if ready != nil {
		ready <- listener.Addr()
	}

	select {
	case err := <-served:
		return fmt.Errorf("serve stations: %w", err)
	case <-ctx.Done():
		return shutdown(ctx, server, served)
	}
}

// shutdown stops the server and waits for its serve loop to end.
//
// Shutdown does not close or wait for hijacked connections, and every
// WebSocket is one. shutdownTimeout therefore does not drain stations: M1
// adds its own drain step that closes each socket with 1001 Going Away
// (RFC 6455 section 7.4.1), a few at a time.
func shutdown(
	ctx context.Context, server stationServer, served <-chan error,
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
		return fmt.Errorf("serve stations: %w", err)
	}

	return nil
}

// unavailable answers every station request until the WebSocket transport
// arrives in M1.
func unavailable(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "ocpp-gateway: station transport not available yet",
		http.StatusServiceUnavailable)
}
