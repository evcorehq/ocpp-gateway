//go:build !unit && !integration

package relay_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
	"github.com/evcorehq/ocpp-gateway/relay"
)

// Values of the example program.
const (
	// stationFrameLimit is the largest frame a station may send: 1 MiB.
	stationFrameLimit = 1 << 20
	// headerTimeout bounds the HTTP headers of the WebSocket handshake.
	headerTimeout = 10 * time.Second
)

// nowhere is a queue that drops every message. A program uses a queue
// backend, such as PostgreSQL.
type nowhere struct{}

func (nowhere) Publish(context.Context, ocppgateway.Message) error {
	return nil
}

func (nowhere) Receive(ctx context.Context) (ocppgateway.Message, error) {
	<-ctx.Done()

	return ocppgateway.Message{}, fmt.Errorf("receive: %w", ctx.Err())
}

// A gateway program serves the relay on its station listener, runs it
// until it stops, and then drains it.
func Example() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	stations := relay.New(nowhere{}, "gateway-1", relay.Options{
		OnError:        func(err error) { logger.Warn("relay", "error", err) },
		ConnectTimeout: relay.DefaultConnectTimeout,
		ReadLimit:      stationFrameLimit,
	})

	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan error)

	go func() { ran <- stations.Run(ctx) }()

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	server := &http.Server{
		Addr:              ":9000",
		Handler:           stations,
		ReadHeaderTimeout: headerTimeout,
	}

	_ = server // server.ListenAndServe() serves the stations.

	// On stop: drain the sockets, then stop applying the core's messages.
	err := stations.Drain(context.Background())

	cancel()

	fmt.Println("drained:", err == nil)
	fmt.Println("run:", <-ran)
	// Output:
	// drained: true
	// run: <nil>
}
