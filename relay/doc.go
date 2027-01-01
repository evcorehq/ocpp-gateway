// Package relay joins the station WebSockets to the core. It is the working
// part of the gateway program.
//
// A [Relay] serves the station connections with ocppws and moves every text
// frame between the socket and the queue, unread. It speaks the gateway
// contract of ocppapi: it publishes Connect, Frame and Closed, and it applies
// the ConnectResult, FrameHandled, Send and Close that the core publishes. It
// never parses an OCPP message and never decides whether a station may connect.
//
// # Operators
//
// Several operators can share one engine, and two of them can use the same
// station identity ([ADR 0040]). The host name of the request names the
// operator: with [Options.StationDomain] "example.com", a station of the
// operator with the slug "energia-sur" connects to energia-sur.example.com. A
// host name outside the domain belongs to the operator "default". A deeper name
// below the domain gives 404. The core refuses an operator that does not exist.
//
// # Connections
//
// For each WebSocket upgrade the relay gives the socket a new connection id and
// publishes Connect with the facts of the HTTP request. It holds the upgrade
// until the core answers with ConnectResult:
//
//   - Accepted with a subprotocol: the relay completes the upgrade with that
//     subprotocol and starts to move frames.
//   - Accepted with no subprotocol: the station offered none that the core
//     agrees to. ocppws completes the upgrade without the header and closes
//     the socket at once with 1002 (OCPP-J 1.6 section 3.2), and the relay
//     publishes Closed.
//   - Refused: the relay refuses the upgrade with the HTTP status the core
//     names, for example 404 for an unknown station (OCPP-J 1.6 section 3.2).
//   - No answer within [Options.ConnectTimeout]: the relay refuses the upgrade
//     with 503 Service Unavailable, publishes Closed, and the station tries
//     again later.
//
// A connection id is never reused. The relay drops a message from the core
// whose connection id names a socket that is already closed.
//
// Every message to the core carries the slug of the operator, the station id,
// the connection id, the gateway node and the agreed subprotocol, so a core
// without a record of the station rebuilds the link from any message ([ADR
// 0030] section 4). A Frame also carries the time the relay read it.
//
// # Recovery
//
// The relay keeps a station's socket open while the core is away ([ADR 0030]
// sections 2 and 3). The frames wait in the queue, and the core takes them in
// order when it is back. While the queue itself is down, they wait in memory
// and go out in order when it works again. The socket closes with 1011 "core
// unavailable", and the station goes offline as the spec allows, when the
// frames of the station that the core is not done with reach one of these
// limits:
//
//   - the oldest is 30 seconds old: the station's own CALL has timed out;
//   - 2 MiB wait: two frames of the largest size. Each frame counts with 512
//     bytes more than its size. The number of frames has no limit of its own,
//     because a 2.1 station can send SEND messages while its CALL waits.
//
// Once the socket is closed, frames that wait for 30 seconds are dropped.
// Closed waits until the queue is back, because nothing else tells the core
// that the station is offline. When the queue did not take the Connect either,
// the core needs no Closed.
// One case is left: the queue takes the Connect, but its answer to the gateway
// gets lost in the same outage. Then the core can show the station as connected
// until it connects again. Keeping every such Closed would need memory without
// a limit, because each station tries again and again during an outage.
//
// Each Frame has a number, and the core ends it with FrameHandled. So the relay
// counts these frames without a question to the queue.
//
// In the other direction, a station has 30 seconds to take a frame. A station
// that does not read is closed with 1011 "station does not read".
//
// [Relay.Run] sends the heartbeat of the node every 10 seconds, with a boot id
// that is new for each process ([ADR 0030] section 5). The core answers to the
// queue destination of that boot id. When no beat has reached the queue for 20
// seconds, the relay closes every socket with 1011 and the stations connect
// again. The core closes the node's links at 30 seconds, so the sockets are
// gone first and no frame of a closed link follows.
//
// The queue may deliver a message of the core twice. The relay writes it to the
// socket once: it checks the id of each delivery.
//
// # Telemetry
//
// [Options] takes a logger and the OpenTelemetry providers of the program. Each
// connection request, each frame and each close is one trace ([ADR 0037]). A
// connection is not a trace, because it can stay open for weeks: the attribute
// ocpp.connection_id joins its messages. The trace of a message goes to the
// core in its traceparent, and the relay goes on with the trace of each message
// of the core. The relay ignores the traceparent header of a station: a station
// is not trusted. Nothing records a frame or an Authorization header, and no
// metric names a station.
//
// # Stopping
//
// [Relay.Drain] stops the relay: it refuses every new upgrade with 503, closes
// each open socket with 1001 Going Away (RFC 6455 section 7.4.1), publishes
// Closed for each, and waits until every connection has ended.
//
// [ADR 0030]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0030-gateway-link-recovery-and-contract.md
// [ADR 0037]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0037-opentelemetry.md
// [ADR 0040]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0040-operators.md
package relay
