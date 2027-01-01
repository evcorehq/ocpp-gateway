//go:build !unit && !functional

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppqueue/driver"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// stopLimit is the time that the README gives the gateway to stop.
	stopLimit = 10 * time.Second
	// connecting is the number of stations that connect while the server hangs.
	connecting = 8
	// one is room for one value.
	one = 1
)

// The gateway stops within 10 seconds, also when the queue server hangs while
// stations connect (ADR 0030 section 8 of evcorehq/ocpp).
func TestRun_StopsWhileTheQueueHangs(t *testing.T) {
	t.Parallel()

	server, address := startRedis(t)
	settings := map[string]string{
		ocppgateway.EnvQueueURL:             address,
		ocppgateway.EnvStationListenAddress: "127.0.0.1:0",
	}

	getenv := func(name string) string { return settings[name] }
	ctx, stop := context.WithCancel(t.Context())
	ready, exit := make(chan net.Addr, one), make(chan int, one)

	listening := func(address net.Addr) { ready <- address }

	go func() {
		exit <- run(ctx, getenv, io.Discard, listening, driver.Open)
	}()

	listener := <-ready

	docker(t, "pause", server)
	defer docker(t, "unpause", server)

	asked := make(chan struct{}, connecting)

	for range connecting {
		go connect(t, listener, asked)
	}

	for range connecting {
		<-asked
	}

	began := time.Now()

	stop()
	<-exit

	if took := time.Since(began); took > stopLimit {
		t.Errorf("the gateway stopped after %v, want %v", took, stopLimit)
	}
}

// startRedis runs a Redis server and returns it with its address.
//
//nolint:ireturn // testcontainers has no other type for a stopped start.
func startRedis(t *testing.T) (testcontainers.Container, string) {
	t.Helper()

	if os.Getenv("TESTDB_REQUIRE_DOCKER") == "" {
		if runtime.GOOS == "windows" {
			t.Skip("the image of the server needs Linux containers")
		}

		testcontainers.SkipIfProviderIsNotHealthy(t)
	}

	server, err := testcontainers.Run(
		t.Context(), "redis:8",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections"),
			wait.ForListeningPort("6379/tcp"),
		),
	)
	testcontainers.CleanupContainer(t, server)

	if err != nil {
		t.Fatal(err)
	}

	address, err := server.Endpoint(t.Context(), "redis")
	if err != nil {
		t.Fatal(err)
	}

	return server, address
}

// docker runs docker pause or docker unpause on the container.
func docker(t *testing.T, verb string, server testcontainers.Container) {
	t.Helper()

	//nolint:gosec // The test names the command.
	out, err := exec.CommandContext(
		context.WithoutCancel(t.Context()),
		"docker", verb, server.GetContainerID(),
	).CombinedOutput()
	if err != nil {
		t.Errorf("docker %s: %v: %s", verb, err, out)
	}
}

// connect sends the handshake of a station, reports it on asked, and waits for
// the answer.
func connect(t *testing.T, listener net.Addr, asked chan<- struct{}) {
	t.Helper()

	//nolint:exhaustruct_v5 // The other hooks stay off.
	trace := &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) {
			asked <- struct{}{}
		},
	}

	request, err := http.NewRequestWithContext(
		httptrace.WithClientTrace(t.Context(), trace), http.MethodGet,
		"http://"+listener.String()+"/CP001", http.NoBody,
	)
	if err != nil {
		t.Error(err)

		return
	}

	request.Header = http.Header{
		"Connection": {"Upgrade"}, "Upgrade": {"websocket"},
		"Sec-Websocket-Version": {"13"},
		"Sec-Websocket-Key":     {"dGhlIHNhbXBsZSBub25jZQ=="},
	}

	response, err := http.DefaultClient.Do(request)
	if err == nil {
		_ = response.Body.Close()
	}
}
