package relay

import (
	"context"
	"errors"
	"sync"

	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
)

// outboxLimit is how many messages of the core may wait for one socket.
// The core sends at most one CALL at a time per station (OCPP-J 1.6
// section 4.1.1), so a longer queue means the socket does not keep up. The
// relay then closes it with 1011.
const outboxLimit = 1024

// signalBuffer lets one wake-up or one ConnectResult wait without a reader.
const signalBuffer = 1

// noCode means the relay has not chosen a close code yet.
const noCode = 0

// connection is one station socket, from its upgrade request to its close.
type connection struct {
	socket      *ocppjws.Conn
	result      chan *gateway.ConnectResult
	wake        chan struct{}
	id          string
	station     string
	closeReason string
	outbox      []*gateway.CoreMessage
	closeCode   int
	mu          sync.Mutex
	full        bool
}

// newConnection returns a connection of station with the connection id id.
func newConnection(station, id string) *connection {
	return &connection{
		socket:      nil,
		result:      make(chan *gateway.ConnectResult, signalBuffer),
		wake:        make(chan struct{}, signalBuffer),
		id:          id,
		station:     station,
		closeReason: "",
		outbox:      nil,
		closeCode:   noCode,
		mu:          sync.Mutex{},
		full:        false,
	}
}

// answer hands the ConnectResult of the core to the waiting upgrade. A
// second answer, for example a message delivered twice, is dropped.
func (c *connection) answer(result *gateway.ConnectResult) {
	select {
	case c.result <- result:
	default:
	}
}

// push queues a Send or Close of the core for the socket. When the outbox
// is full, the socket closes with 1011 and further messages are dropped.
func (c *connection) push(msg *gateway.CoreMessage) {
	c.mu.Lock()

	switch {
	case c.full:
	case len(c.outbox) >= outboxLimit:
		c.full = true
		c.outbox = append(c.outbox, &gateway.CoreMessage{
			StationId:    c.station,
			ConnectionId: c.id,
			Body: &gateway.CoreMessage_Close{
				Close: &gateway.Close{
					Code:   codeInternalError,
					Reason: reasonTooManyFrames,
				},
			},
		})
	default:
		c.outbox = append(c.outbox, msg)
	}

	c.mu.Unlock()

	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// take returns the waiting messages and empties the outbox.
func (c *connection) take() []*gateway.CoreMessage {
	c.mu.Lock()
	defer c.mu.Unlock()

	msgs := c.outbox
	c.outbox = nil

	return msgs
}

// attach sets the socket once the upgrade is complete. When a close was
// asked for before, for example by a drain, it closes the socket at once.
func (c *connection) attach(socket *ocppjws.Conn) {
	c.mu.Lock()
	c.socket = socket
	code, reason := c.closeCode, c.closeReason
	c.mu.Unlock()

	if code != noCode {
		_ = socket.Close(code, reason)
	}
}

// setCloseStatus records the close code and reason the relay chose. The
// first one wins.
func (c *connection) setCloseStatus(code int, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closeCode == noCode {
		c.closeCode = code
		c.closeReason = reason
	}
}

// close records the code and reason and closes the socket, if it is open
// yet.
func (c *connection) close(code int, reason string) {
	c.setCloseStatus(code, reason)

	c.mu.Lock()
	socket := c.socket
	c.mu.Unlock()

	if socket != nil {
		_ = socket.Close(code, reason)
	}
}

// closeStatus returns the close code and reason that Closed reports: the
// one the relay chose, else the one in err from the socket.
func (c *connection) closeStatus(err error) (int, string) {
	c.mu.Lock()
	code, reason := c.closeCode, c.closeReason
	c.mu.Unlock()

	if code != noCode {
		return code, reason
	}

	if errors.Is(err, ocppjws.ErrBinaryMessage) {
		return codeUnsupportedData, ""
	}

	if closed, ok := errors.AsType[*ocppjws.CloseError](err); ok {
		return closed.Code, closed.Reason
	}

	return codeAbnormalClosure, ""
}

// write sends the messages of the core to the socket in order until done
// closes or a Close of the core closes the socket.
func (c *connection) write(ctx context.Context, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		case <-c.wake:
		}

		if !c.deliver(ctx, c.take()) {
			return
		}
	}
}

// deliver applies msgs to the socket in order. It reports false once the
// socket is closing.
func (c *connection) deliver(
	ctx context.Context,
	msgs []*gateway.CoreMessage,
) bool {
	for _, msg := range msgs {
		if closing := msg.GetClose(); closing != nil {
			c.close(int(closing.GetCode()), closing.GetReason())

			return false
		}

		err := c.socket.Write(ctx, msg.GetSend().GetData())
		if err != nil {
			c.close(codeInternalError, "")

			return false
		}
	}

	return true
}
