# queuetest

```go
import "github.com/evcorehq/ocpp-gateway/queue/queuetest"
```

Package queuetest checks that a backend of the queue port keeps the rules of
package queue.

A backend's own tests call [Run] with a function that opens a fresh, empty queue
for each check:

```go
func TestBroker(t *testing.T) {
    queuetest.Run(t, func(t *testing.T) queuetest.Backend {
        broker := memory.NewBroker()

        return queuetest.Backend{...}
    })
}
```

Redelivery after a receiver dies depends on how the backend learns of the death,
so each backend tests it itself.

## Reference

| Name | What it is |
| --- | --- |
| [`Run`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/queuetest#Run) | Run runs every check against the backend that open returns. |
| [`Backend`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/queuetest#Backend) | Backend is one fresh, empty queue, opened at its ends. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/queuetest).
This package is part of [`ocpp-gateway`](../../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Run]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/queuetest#Run
