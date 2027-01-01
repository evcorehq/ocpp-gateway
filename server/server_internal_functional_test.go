//go:build !unit && !integration

package server

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppqueue/memory"
)

const (
	network  = "tcp"
	loopback = "127.0.0.1:0"
)

// errFake is the error that fakeServer returns.
var errFake = errors.New("fake failure")

// fakeServer is a stationServer whose Serve and Shutdown results the test
// sets.
type fakeServer struct {
	serveErr    error
	shutdownErr error
	stopped     chan struct{}
	// closed says whether Close ran.
	closed bool
}

// Serve returns serveErr at once, or after Shutdown when stopped is set.
func (f *fakeServer) Serve(net.Listener) error {
	if f.stopped != nil {
		<-f.stopped
	}

	return f.serveErr
}

// Shutdown ends Serve and returns shutdownErr.
func (f *fakeServer) Shutdown(context.Context) error {
	if f.stopped != nil && f.shutdownErr == nil {
		close(f.stopped)
	}

	return f.shutdownErr
}

// Close keeps that it ran.
func (f *fakeServer) Close() error {
	f.closed = true

	return nil
}

// wantClosed checks that only a failed Shutdown closes the server: what it
// leaves open must not outlive Serve.
func (f *fakeServer) wantClosed(t *testing.T) {
	t.Helper()

	if want := f.shutdownErr != nil; f.closed != want {
		t.Errorf("closed = %t, want %t", f.closed, want)
	}
}

// fakeDrainer is a drainer that returns err.
type fakeDrainer struct {
	err error
}

func (f fakeDrainer) Drain(context.Context) error { return f.err }

func TestRunServer_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		server *fakeServer
		drain  error
		want   string
	}{
		{
			name: "serve fails before stop",
			server: &fakeServer{
				serveErr: errFake, shutdownErr: nil, stopped: nil,
				closed: false,
			},
			drain: nil,
			want:  "serve stations: fake failure",
		},
		{
			name: "shutdown fails",
			server: &fakeServer{
				serveErr:    nil,
				shutdownErr: errFake,
				stopped:     make(chan struct{}),
				closed:      false,
			},
			drain: nil,
			want:  "stop station listener: fake failure",
		},
		{
			name: "drain fails",
			server: &fakeServer{
				serveErr:    nil,
				shutdownErr: nil,
				stopped:     make(chan struct{}),
				closed:      false,
			},
			drain: errFake,
			want:  "drain stations: fake failure",
		},
		{
			name: "serve ends with another error on stop",
			server: &fakeServer{
				serveErr:    errFake,
				shutdownErr: nil,
				stopped:     make(chan struct{}),
				closed:      false,
			},
			drain: nil,
			want:  "serve stations: fake failure",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := runServerStopped(t, test.server, test.drain)
			if err == nil || err.Error() != test.want {
				t.Errorf("runServer = %v, want %q", err, test.want)
			}

			test.server.wantClosed(t)
		})
	}
}

// runServerStopped runs runServer on server with a context that is already
// cancelled, so a server that does not fail at once is stopped.
func runServerStopped(t *testing.T, server *fakeServer, drain error) error {
	t.Helper()

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(t.Context(), network, loopback)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	if server.stopped != nil {
		cancel()
		t.Cleanup(func() { releaseServe(server.stopped) })
	}

	defer cancel()

	return runServer(ctx, server, fakeDrainer{err: drain},
		[]stationListener{{Listener: listener, tls: false}})
}

// releaseServe ends a fake Serve that a failed Shutdown left blocked.
func releaseServe(stopped chan struct{}) {
	select {
	case <-stopped:
	default:
		close(stopped)
	}
}

// The address for wss never takes plain connections, also for settings that no
// loader has checked.
func TestServe_TLSAddressWithoutCertificate(t *testing.T) {
	t.Parallel()

	settings := new(ocppgateway.Settings)
	settings.StationListenAddress = loopback
	settings.StationTLSListenAddress = loopback

	options := new(Options)

	err := Serve(t.Context(), memory.NewBroker().Open(), *settings, *options)
	if !errors.Is(err, ocppgateway.ErrInvalidSettings) {
		t.Errorf("Serve = %v, want ErrInvalidSettings", err)
	}
}
