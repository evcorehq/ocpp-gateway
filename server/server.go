// Package server serves the stations of a gateway node: the station listeners,
// and package relay behind them.
//
// The program cmd/ocpp-gateway is this package with the settings, a queue
// server and the telemetry. Use it in a program that also runs the core in the
// same process ([ADR 0049] of evcorehq/ocpp). Both sides then share a queue in
// memory.
//
// [Serve] beats on the queue, and opens the listeners only after the first
// beat, so a station never connects to a node that cannot reach the queue. When
// its context ends, it takes no new station, closes every socket with 1001
// Going Away and publishes Closed for each.
//
// [ADR 0049]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0049-small-install-in-one-program.md
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppgateway/relay"
	"github.com/evcorehq/ocppqueue"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// defaultReadLimit keeps the frame size limit of ocppws, 1 MiB.
const defaultReadLimit = 0

// one is room for one result of a goroutine, so it never blocks when nobody
// reads it.
const one = 1

// shutdownTimeout bounds the stop: the open requests of the listeners and the
// drain of the sockets (ADR 0030 section 8). A station has 5 seconds to answer
// the close. readHeaderTimeout bounds how long a station may take to send the
// HTTP headers of its WebSocket handshake. The station server sets no
// ReadTimeout or WriteTimeout: they would put a deadline on the connection and
// cut long-lived WebSockets. net/http clears the read deadline once the headers
// are read. idleTimeout bounds how long a connection stays open between two
// HTTP requests. It does not reach a WebSocket.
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

// Options change what [Serve] reports. The zero value is ready to use.
type Options struct {
	// Logger, when not nil, gets the lines of [relay.Options], and one for
	// each listener.
	Logger *slog.Logger

	// TracerProvider and MeterProvider, when not nil, get the traces and the
	// metrics of [relay.Options].
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider

	// Listening, when not nil, gets the address of each listener once every
	// one is open. Serve calls it before it takes the first station.
	Listening func(address net.Addr)
}

// stationServer is the part of *http.Server that the gateway uses. Tests
// replace it to reach the error paths of a real server.
type stationServer interface {
	Serve(listener net.Listener) error
	Shutdown(ctx context.Context) error
	Close() error
}

// drainer is the part of *relay.Relay that the stop uses.
type drainer interface {
	Drain(ctx context.Context) error
}

// Serve serves the stations of the gateway node in settings until ctx ends, and
// moves their frames to and from queue. It ignores the settings of the queue
// server, the log and the telemetry. The stop takes at most 6 seconds while the
// queue answers, and then Serve returns nil.
//
// It returns an error when it cannot use a certificate or open a listener, when
// a listener fails, or when the stop takes too long. The caller closes queue
// after Serve has returned.
//
// When the queue is away for the whole stop, the goroutines that report the
// end of a connection still try after Serve has returned. They end with the
// program.
func Serve(
	ctx context.Context,
	queue ocppqueue.Queue,
	settings ocppgateway.Settings,
	options Options,
) error {
	if options.Logger == nil {
		options.Logger = slog.New(slog.DiscardHandler)
	}

	logger := options.Logger

	tlsConfig, err := settings.TLSConfig(logger)
	if err != nil {
		return fmt.Errorf("station TLS: %w", err)
	}

	if settings.StationTLSListenAddress != "" && tlsConfig == nil {
		return fmt.Errorf("%w: %s needs a certificate and its key",
			ocppgateway.ErrInvalidSettings,
			ocppgateway.EnvStationTLSListenAddress)
	}

	stations := relay.New(queue, settings.GatewayID, relay.Options{
		Logger:         logger,
		TracerProvider: options.TracerProvider,
		MeterProvider:  options.MeterProvider,
		StationDomain:  settings.StationDomain,
		ConnectTimeout: relay.DefaultConnectTimeout,
		ReadLimit:      defaultReadLimit,
	})

	stopRelay := runRelay(ctx, stations)
	defer stopRelay()

	logger.InfoContext(ctx, "waiting for the queue",
		"gateway_id", settings.GatewayID)

	select {
	case <-stations.Ready():
	case <-ctx.Done():
		return nil
	}

	listeners, err := listenAll(ctx, settings, tlsConfig)
	if err != nil {
		return err
	}

	announce(ctx, listeners, options)

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Handler:           stations,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	return runServer(ctx, server, stations, listeners)
}

// announce logs the address of each listener and passes it to the caller.
func announce(
	ctx context.Context, listeners []stationListener, options Options,
) {
	for _, listener := range listeners {
		options.Logger.InfoContext(ctx, "gateway listening",
			"address", listener.Addr().String(), "tls", listener.tls)

		if options.Listening != nil {
			options.Listening(listener.Addr())
		}
	}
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

// stationListener is a listener for stations.
type stationListener struct {
	net.Listener

	// tls says whether the stations speak wss here.
	tls bool
}

// listenAll opens the station listeners of settings: one with TLS when
// tlsConfig is not nil, or else a plain one. With an address for TLS of its
// own, both are open.
func listenAll(
	ctx context.Context,
	settings ocppgateway.Settings,
	tlsConfig *tls.Config,
) ([]stationListener, error) {
	first := tlsConfig
	if settings.StationTLSListenAddress != "" {
		first = nil
	}

	listener, err := listen(ctx, settings.StationListenAddress, first)
	if err != nil {
		return nil, err
	}

	if settings.StationTLSListenAddress == "" {
		return []stationListener{listener}, nil
	}

	second, err := listen(ctx, settings.StationTLSListenAddress, tlsConfig)
	if err != nil {
		return nil, errors.Join(err, listener.Close())
	}

	return []stationListener{listener, second}, nil
}

// listen opens a station listener on address, with TLS when tlsConfig is not
// nil.
func listen(
	ctx context.Context, address string, tlsConfig *tls.Config,
) (stationListener, error) {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", address)
	if err != nil {
		return stationListener{}, fmt.Errorf("listen for stations: %w", err)
	}

	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
	}

	return stationListener{Listener: listener, tls: tlsConfig != nil}, nil
}

// runServer serves the stations on the listeners until ctx ends or one of them
// fails. Then it stops the server and drains the sockets.
func runServer(
	ctx context.Context,
	server stationServer,
	stations drainer,
	listeners []stationListener,
) error {
	served := make(chan error, len(listeners))

	for _, listener := range listeners {
		go func() { served <- server.Serve(listener) }()
	}

	select {
	case err := <-served:
		// The other listener stops too, and the drain closes its stations.
		return errors.Join(
			fmt.Errorf("serve stations: %w", err),
			shutdown(ctx, server, stations),
		)
	case <-ctx.Done():
	}

	err := shutdown(ctx, server, stations)
	if err != nil {
		return err
	}

	for range listeners {
		err = <-served
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve stations: %w", err)
		}
	}

	return nil
}

// shutdown stops the listeners and drains the sockets, both within
// shutdownTimeout.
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
) error {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), shutdownTimeout,
	)
	defer cancel()

	drained := make(chan error, one)

	go func() { drained <- stations.Drain(ctx) }()

	var errs []error

	err := server.Shutdown(ctx)
	if err != nil {
		// A request that never ends keeps its connection until Close.
		errs = append(errs,
			fmt.Errorf("stop station listener: %w", err), server.Close())
	}

	err = <-drained
	if err != nil {
		errs = append(errs, fmt.Errorf("drain stations: %w", err))
	}

	return errors.Join(errs...)
}
