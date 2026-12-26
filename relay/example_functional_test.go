//go:build !unit && !integration

package relay_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue/memory"
	"github.com/evcorehq/ocpp-gateway/relay"
)

// Values of the example program.
const (
	// stationFrameLimit is the largest frame a station may send: 1 MiB.
	stationFrameLimit = 1 << 20
	// headerTimeout bounds the HTTP headers of the WebSocket handshake.
	headerTimeout = 10 * time.Second
)

// A gateway program runs the relay, opens the station listener once the
// relay is ready, and drains the relay when it stops. The program uses the
// PostgreSQL queue; this example uses the in-memory one.
func Example() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	end, err := memory.NewBroker().Gateway("gateway-1")
	if err != nil {
		fmt.Println(err)

		return
	}

	stations := relay.New(end, "gateway-1", relay.Options{
		Logger:         logger,
		TracerProvider: nil, // package telemetry gives both providers
		MeterProvider:  nil,
		StationDomain:  "",
		ConnectTimeout: relay.DefaultConnectTimeout,
		ReadLimit:      stationFrameLimit,
	})

	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan error)

	go func() { ran <- stations.Run(ctx) }()

	// The first beat is on the queue: stations may connect.
	<-stations.Ready()

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Addr:              ":9000",
		Handler:           stations,
		ReadHeaderTimeout: headerTimeout,
	}

	_ = server // server.ListenAndServe() serves the stations.

	// On stop: drain the sockets, then stop beating and receiving.
	err = stations.Drain(context.Background())

	cancel()

	fmt.Println("drained:", err == nil)
	fmt.Println("run:", <-ran)
	// Output:
	// drained: true
	// run: <nil>
}
