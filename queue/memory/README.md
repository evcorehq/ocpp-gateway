# memory

```go
import "github.com/evcorehq/ocpp-gateway/queue/memory"
```

Package memory is an in-memory backend of the queue port.

It keeps the rules of package queue inside one process: order per station, one
consumer per station at a time, at least once, and a sequence number per
message. Use it in tests and in programs that run the gateway and the core in
one process. Messages live only as long as the [Broker].

## Example

A message stays on the queue until its receiver acknowledges it. The core
releases the first delivery, so it gets the same message again.

```go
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
```

Output:

```text
1 frame
1 frame
```

## Reference

| Name | What it is |
| --- | --- |
| [`Broker`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory#Broker) | Broker holds the messages of both directions, the station locks and the node beats. |
| [`NewBroker`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory#NewBroker) | NewBroker returns an empty broker. |
| [`Core`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory#Core) | Core is the core end of a broker. |
| [`Gateway`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory#Gateway) | Gateway is the end of one gateway node. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory).
This package is part of [`ocpp-gateway`](../../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Broker]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/memory#Broker
