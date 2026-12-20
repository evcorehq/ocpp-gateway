package ocppgateway

import "context"

// Message is one gateway contract message on the queue.
//
// StationID is the charging station identity: the last segment of the
// connection URL path (OCPP-J 1.6, 2.0.1 and 2.1, section 3.1.1). The queue
// keys every message by it, so the messages of one station keep their order
// and one core instance serves a station at a time.
//
// Body is one encoded gateway contract message (Connect, ConnectResult,
// Frame, Send, Closed or Close). The queue does not read it.
type Message struct {
	StationID string
	Body      []byte
}

// Queue is the port that carries the gateway contract between the gateway
// and the core. A backend (PostgreSQL, NATS JetStream or Kafka) implements
// it.
//
// Implementations are safe for concurrent use. Every method returns an
// error when ctx ends before the work is done.
type Queue interface {
	// Publish puts a message for the core on the queue: Connect, Frame or
	// Closed.
	Publish(ctx context.Context, msg Message) error

	// Receive waits for the next message from the core for a station that
	// this gateway node holds: ConnectResult, Send or Close.
	Receive(ctx context.Context) (Message, error)
}
