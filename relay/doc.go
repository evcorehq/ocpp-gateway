// Package relay joins the station WebSockets to the core. It is the working
// part of the gateway program.
//
// A [Relay] serves the station connections with ocppj-ws and moves every
// text frame between the socket and the [ocppgateway.Queue], unread. It
// speaks the gateway contract of ocppapi: it publishes Connect, Frame and
// Closed, and it applies the ConnectResult, Send and Close that the core
// publishes. It never parses an OCPP message and never decides whether a
// station may connect.
//
// # Connections
//
// For each WebSocket upgrade the relay gives the socket a new connection id
// and publishes Connect with the facts of the HTTP request. It holds the
// upgrade until the core answers with ConnectResult:
//
//   - Accepted with a subprotocol: the relay completes the upgrade with that
//     subprotocol and starts to move frames.
//   - Accepted with no subprotocol: the station offered none that the core
//     agrees to. ocppj-ws completes the upgrade without the header and closes
//     the socket at once with 1002 (OCPP-J 1.6 section 3.2), and the relay
//     publishes Closed.
//   - Refused: the relay refuses the upgrade with the HTTP status the core
//     names, for example 404 for an unknown station (OCPP-J 1.6 section 3.2).
//   - No answer within [Options.ConnectTimeout]: the relay refuses the
//     upgrade with 503 Service Unavailable, publishes Closed, and the
//     station tries again later.
//
// A connection id is never reused. The relay drops a message from the core
// whose connection id names a socket that is already closed.
//
// # Stopping
//
// [Relay.Drain] stops the relay: it refuses every new upgrade with 503,
// closes each open socket with 1001 Going Away (RFC 6455 section 7.4.1),
// publishes Closed for each, and waits until every connection has ended.
package relay
