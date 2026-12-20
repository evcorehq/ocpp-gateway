// Package ocppgateway holds the reusable parts of the OCPP-J gateway program,
// which joins the WebSocket connections of the charging stations to the OCPP
// core.
//
// The gateway holds the station sockets. It moves the OCPP-J text frames
// between each station and the core without reading them. It never parses an
// OCPP message, never decides whether a station may connect, and holds no
// OCPP session. The core does all of that.
//
// The two programs always run apart and talk through a queue, keyed by the
// station identity. Every message on the queue is one message of the gateway
// contract: Connect, ConnectResult, Frame, Send, Closed and Close.
package ocppgateway
