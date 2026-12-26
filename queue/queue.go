// Package queue is the port that carries the gateway contract between the
// gateway and the core.
//
// The gateway holds the station sockets and the core runs the OCPP sessions.
// They always run apart and talk only through this port (ADRs 0009, 0011 and
// 0030 of github.com/evcorehq/ocpp). Every [Message] carries one encoded
// gateway contract message. The port never reads it.
//
// # Two ends
//
// A backend opens the port at one of two ends. Both have Publish and Receive
// ([Queue]):
//
//   - [Core], the core end. Publish sends a message to the gateway node named
//     in [Message.Node]: ConnectResult, Send or Close. Receive returns the
//     messages of every gateway node: Connect, Frame and Closed. It also
//     locks a station for the Command API and watches the gateway nodes.
//   - [Gateway], the end of one gateway node. Publish sends a message to the
//     core: Connect, Frame or Closed. Receive returns only the messages that
//     the core sent to this node. It also beats for the node and reports the
//     backlog of a station.
//
// # What every backend guarantees
//
//   - Order per station. The messages of one station reach the other end in
//     the order their Publish calls returned. Messages to the core are
//     ordered per station across all gateway nodes; messages to a gateway
//     node are ordered per station within that node. Publish order is not
//     socket order: a station that reconnects through another node can
//     publish its new Connect before the old node notices the drop and
//     publishes Closed. The core tells the sockets apart by connection id
//     and drops a message of a socket that is no longer the station's
//     (ADR 0030 section 4).
//   - One consumer per station at a time. A message of a station is not
//     delivered while an earlier message of the same station, to the same
//     end, is in flight, or while [Core.LockStation] holds the station. So
//     the receivers of one end may run in parallel without breaking the
//     order of a station, and a CALL from the CSMS never overtakes the
//     CALLRESULT the core is still working on.
//   - At least once. A message stays on the queue until its [Delivery] is
//     acknowledged, after the work is done. When the receiver releases it,
//     or dies before it acknowledges, the message is delivered again before
//     any later message of the station.
//   - Dedupe. [Delivery.Seq] grows with every message of a station in one
//     direction, so a receiver that stores the last sequence it applied
//     skips a repeat. The core also applies a repeated OCPP message only
//     once (ADR 0012).
//
// A station is keyed by its operator and its identity ([StationID]), compared
// without regard to case (ADRs 0027 and 0040): "default/CP-1" and
// "default/cp-1" are one station, with one order and one lock.
// "energia-sur/CP-1" is another one.
//
// # Node liveness
//
// A gateway node beats with [Gateway.Beat], with a boot id that is new each
// time the node starts. [Core.Nodes] lists the nodes with the age of their
// last beat. A node whose beats stopped is gone, and a new boot id means the
// node restarted: the core closes the sessions of that node, and
// [Core.Forget] removes a node that is gone.
//
// # Backends
//
// Package memory holds an in-memory backend for tests and for programs that
// run both ends in one process. Package postgres holds the PostgreSQL
// backend, the default. Package queuetest checks that a backend keeps the
// rules above.
package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrInvalidMessage reports a message that a backend cannot publish: an
// empty station identity, or a node that does not fit the end.
var ErrInvalidMessage = errors.New("invalid queue message")

// ErrInvalidNode reports an empty gateway node id or boot id.
var ErrInvalidNode = errors.New("invalid gateway node")

// ErrSettled reports a second Ack or Release on the same [Delivery].
var ErrSettled = errors.New("delivery already settled")

// DefaultOperator is the slug of the operator that every engine has (ADR 0040
// of evcorehq/ocpp).
const DefaultOperator = "default"

// Message is one gateway contract message on the queue.
type Message struct {
	// StationID names the station on the queue, as the function [StationID]
	// returns it. The queue orders and locks by it, compared without regard
	// to case.
	StationID string

	// Node is the gateway node that holds the station's socket: the
	// gateway_id of the contract envelope. On a message to the core it
	// names the sender, and the gateway end fills it in. On a message to a
	// gateway node the core sets it, and the queue routes on it.
	Node string

	// Body is one encoded gateway contract message. The queue does not
	// read it.
	Body []byte
}

// Queue carries the gateway contract at one end. Implementations are safe
// for concurrent use. Every method returns an error when ctx ends before
// the work is done.
type Queue interface {
	// Publish puts msg on the queue for the other end. An invalid message
	// gives an error that wraps ErrInvalidMessage.
	Publish(ctx context.Context, msg Message) error

	// Receive waits for the next message for this end whose station is
	// free here, and returns it as a Delivery. The caller must end every
	// Delivery with Ack or Release: until then the station gets no other
	// message at this end.
	Receive(ctx context.Context) (Delivery, error)
}

// Core is the core end of the queue.
type Core interface {
	Queue

	// LockStation waits until no message of the station is in flight at
	// the core end, and keeps the station's messages from being delivered
	// until unlock is called. The Command API holds it only around
	// publishing its CALL as a Send, so the CALL never overtakes a
	// CALLRESULT the core is still working on (ADR 0030 section 7). It
	// unlocks right after Publish returns, before it waits for the
	// station's answer: the answer is a message of the same station, and
	// it is not delivered while the lock is held. Never call LockStation
	// for a station whose Delivery the caller holds: it would wait for
	// itself.
	LockStation(
		ctx context.Context,
		stationID string,
	) (unlock func(context.Context) error, err error)

	// Nodes returns every gateway node that has beaten, in no order.
	Nodes(ctx context.Context) ([]Node, error)

	// Forget removes the node and every message still waiting for it,
	// since its sockets are gone. Forgetting an unknown node does nothing.
	Forget(ctx context.Context, node string) error
}

// Gateway is the end of one gateway node.
type Gateway interface {
	Queue

	// Beat records that the node is alive now, with the boot id it made
	// when it started (ADR 0030 section 5). A beat with a new boot id drops
	// the messages that the core sent to an earlier boot of the node. A
	// node beats once before it accepts any station, then at a steady
	// interval. An empty boot id gives an error that wraps ErrInvalidNode.
	Beat(ctx context.Context, boot string) error

	// Backlog reports the messages of the station that this node published
	// and the core has not acknowledged yet (ADR 0030 section 2).
	Backlog(ctx context.Context, stationID string) (Backlog, error)
}

// Delivery is one message handed to a receiver, in flight until the
// receiver settles it.
type Delivery interface {
	// Message returns the message.
	Message() Message

	// Seq returns the message's sequence number. It grows with every
	// message of the station in the same direction, and stays the same
	// when the message is delivered again.
	Seq() int64

	// Ack removes the message from the queue: the receiver has done its
	// work. When Ack fails, for example because ctx ended, the message
	// stays and is delivered again. Either way the Delivery is settled: a
	// second Ack or Release gives an error that wraps ErrSettled.
	Ack(ctx context.Context) error

	// Release gives the message back: it is delivered again, before any
	// later message of the station. It releases even when ctx has ended.
	// A second call gives an error that wraps ErrSettled.
	Release(ctx context.Context) error
}

// Node is a gateway node as its last beat left it.
type Node struct {
	// ID is the gateway node id: OCPP_GATEWAY_ID of that node.
	ID string
	// Boot is the boot id of the node's last beat.
	Boot string
	// Age is the time since the last beat, by the backend's clock.
	Age time.Duration
}

// Backlog is what a station has waiting for the core.
type Backlog struct {
	// Messages is how many messages wait.
	Messages int
	// Bytes is the size of their bodies.
	Bytes int64
	// Oldest is the age of the oldest one. Zero when none waits.
	Oldest time.Duration
}

// StationID returns the name of a station on the queue: the slug of its
// operator, a slash and its identity. Two operators can use the same identity
// (ADR 0040), so the identity alone does not name a station. A slug has no
// slash, so two stations never get the same name.
//
// The identity is the last segment of the connection URL path, percent-decoded
// (OCPP-J 1.6, 2.0.1 and 2.1, section 3.1.1). An empty operator means
// [DefaultOperator]. Both ends must use this function, also to lock a station
// and to ask for its backlog.
func StationID(operator, identity string) string {
	if operator == "" {
		operator = DefaultOperator
	}

	return operator + "/" + identity
}

// StationKey returns the key that the queue orders and locks a station by:
// stationID in lower case, so that the identity is compared without regard to
// case. Every backend uses this key as stored data and never
// lowers the identity itself, for example with SQL lower(), whose result
// outside ASCII depends on the database collation. So the queue and the
// core's station registry (ADR 0027) agree on every identity.
func StationKey(stationID string) string {
	return strings.ToLower(stationID)
}

// Check reports whether msg may be published at the end named by node: ""
// for the core end, or the gateway node id. It returns the message as the
// queue stores it, with Node filled in at a gateway end, or an error that
// wraps ErrInvalidMessage. Backends call it in Publish.
func Check(msg Message, node string) (Message, error) {
	switch {
	case msg.StationID == "":
		return Message{}, invalid("empty station identity")
	case node == "" && msg.Node == "":
		return Message{}, invalid("no gateway node to send to")
	case node != "" && msg.Node != "" && msg.Node != node:
		return Message{}, invalid(
			"node " + msg.Node + " is not this gateway node " + node,
		)
	case node != "":
		msg.Node = node
	default:
	}

	return msg, nil
}

func invalid(reason string) error {
	return fmt.Errorf("%w: %s", ErrInvalidMessage, reason)
}
