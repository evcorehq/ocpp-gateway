# queue

```go
import "github.com/evcorehq/ocpp-gateway/queue"
```

Package queue is the port that carries the gateway contract between the gateway
and the core.

The gateway holds the station sockets and the core runs the OCPP sessions. They
always run apart and talk only through this port (ADRs 0009, 0011 and 0030 of
github.com/evcorehq/ocpp). Every [Message] carries one encoded gateway contract
message. The port never reads it.

The package reference also explains:

- [Two ends](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#hdr-Two_ends)
- [What every backend guarantees](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#hdr-What_every_backend_guarantees)
- [Node liveness](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#hdr-Node_liveness)
- [Backends](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#hdr-Backends)

## Example

A gateway node publishes a frame for the core. The core receives it with the
node filled in, answers that node, and acknowledges.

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
```

Output:

```text
core got frame from gateway-a
gateway got send
```

## Reference

| Name | What it is |
| --- | --- |
| [`StationID`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#StationID) | StationID returns the name of a station on the queue: the slug of its operator, a slash and its identity. |
| [`StationKey`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#StationKey) | StationKey returns the key that the queue orders and locks a station by: stationID in lower case, so that the identity is compared without regard to case. |
| [`Backlog`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Backlog) | Backlog is what a station has waiting for the core. |
| [`Core`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Core) | Core is the core end of the queue. |
| [`Delivery`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Delivery) | Delivery is one message handed to a receiver, in flight until the receiver settles it. |
| [`Gateway`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Gateway) | Gateway is the end of one gateway node. |
| [`Message`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Message) | Message is one gateway contract message on the queue. |
| [`Check`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Check) | Check reports whether msg may be published at the end named by node: "" for the core end, or the gateway node id. |
| [`Node`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Node) | Node is a gateway node as its last beat left it. |
| [`Queue`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Queue) | Queue carries the gateway contract at one end. |
| [`DefaultOperator`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#DefaultOperator) | DefaultOperator is the slug of the operator that every engine has (ADR 0040 of evcorehq/ocpp). |
| [`ErrInvalidMessage`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#ErrInvalidMessage) | ErrInvalidMessage reports a message that a backend cannot publish: an empty station identity, or a node that does not fit the end. |
| [`ErrInvalidNode`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#ErrInvalidNode) | ErrInvalidNode reports an empty gateway node id or boot id. |
| [`ErrSettled`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#ErrSettled) | ErrSettled reports a second Ack or Release on the same Delivery. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue).
This package is part of [`ocpp-gateway`](../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Message]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue#Message
