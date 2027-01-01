//go:build !unit && !integration

package server_test

import (
	"context"
	"fmt"
	"net"
	"net/http"

	"github.com/evcorehq/ocppgateway"
	"github.com/evcorehq/ocppgateway/server"
	"github.com/evcorehq/ocppqueue/memory"
)

// A program with the gateway and the core in one process gives both the same
// broker. This one has no core, so it only asks the gateway for a page.
func ExampleServe() {
	settings, err := ocppgateway.LoadStationSettings(func(string) string {
		return "" // the default of each setting; a program passes os.Getenv
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	settings.StationListenAddress = "127.0.0.1:0"

	broker := memory.NewBroker()
	ctx, stop := context.WithCancel(context.Background())
	addresses := make(chan net.Addr, 1)
	ended := make(chan error, 1)

	go func() {
		ended <- server.Serve(ctx, broker.Open(), settings, server.Options{
			Listening: func(address net.Addr) { addresses <- address },
		})
	}()

	answer, err := http.DefaultClient.Do(newRequest(ctx, <-addresses))
	if err != nil {
		fmt.Println(err)
	} else {
		fmt.Println(answer.StatusCode)

		_ = answer.Body.Close()
	}

	stop()
	fmt.Println(<-ended)

	// Output:
	// 426
	// <nil>
}

// newRequest returns a request for a page of the gateway.
func newRequest(ctx context.Context, address net.Addr) *http.Request {
	request, err := http.NewRequestWithContext(
		ctx, http.MethodGet, "http://"+address.String()+"/CP001", http.NoBody,
	)
	if err != nil {
		panic(err)
	}

	return request
}
