//go:build !functional && !integration

package memory_test

import (
	"context"
	"fmt"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/memory"
)

// A message stays on the queue until its receiver acknowledges it. The core
// releases the first delivery, so it gets the same message again.
func ExampleBroker() {
	ctx := context.Background()
	broker := memory.NewBroker()
	core := broker.Core()

	gateway, err := broker.Gateway("gateway-a")
	if err != nil {
		fmt.Println(err)

		return
	}

	err = gateway.Publish(ctx, queue.Message{
		StationID: queue.StationID(queue.DefaultOperator, "CP-1"),
		Node:      "",
		Body:      []byte("frame"),
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	for _, end := range []func(queue.Delivery) error{
		func(first queue.Delivery) error { return first.Release(ctx) },
		func(again queue.Delivery) error { return again.Ack(ctx) },
	} {
		delivery, err := core.Receive(ctx)
		if err != nil {
			fmt.Println(err)

			return
		}

		fmt.Println(delivery.Seq(), string(delivery.Message().Body))

		err = end(delivery)
		if err != nil {
			fmt.Println(err)

			return
		}
	}
	// Output:
	// 1 frame
	// 1 frame
}
