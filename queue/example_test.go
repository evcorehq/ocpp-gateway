//go:build !functional && !integration

package queue_test

import (
	"context"
	"fmt"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/memory"
)

// A gateway node publishes a frame for the core. The core receives it with
// the node filled in, answers that node, and acknowledges.
func Example() {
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

	delivery, err := core.Receive(ctx)
	if err != nil {
		fmt.Println(err)

		return
	}

	frame := delivery.Message()
	fmt.Println("core got", string(frame.Body), "from", frame.Node)

	err = core.Publish(ctx, queue.Message{
		StationID: frame.StationID, Node: frame.Node,
		Body: []byte("send"),
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	err = delivery.Ack(ctx)
	if err != nil {
		fmt.Println(err)

		return
	}

	answer, err := gateway.Receive(ctx)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println("gateway got", string(answer.Message().Body))

	// The next message for the station comes only after this.
	err = answer.Ack(ctx)
	if err != nil {
		fmt.Println(err)
	}
	// Output:
	// core got frame from gateway-a
	// gateway got send
}
