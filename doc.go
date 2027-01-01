// Package ocppgateway holds the reusable parts of the OCPP-J gateway program,
// which joins the WebSocket connections of the charging stations to the OCPP
// core.
//
// The gateway holds the station sockets. It moves the OCPP-J text frames
// between each station and the core without reading them. It never parses an
// OCPP message, never decides whether a station may connect, and holds no
// OCPP session. The core does all of that.
//
// The gateway and the core talk through a queue, keyed by the operator and the
// identity of the station. In a large install they are two programs. In a small
// install, the core runs package server in its own process ([ADR 0049]). Every
// message on the queue is one message of the gateway contract: Connect,
// ConnectResult, Frame, FrameHandled, Send, Closed, Close and the heartbeat of
// the node. The queue is the port of github.com/evcorehq/ocppqueue, and
// [Settings.QueueURL] selects its driver. The gateway uses no database.
//
// # Settings
//
// [LoadSettings] reads the gateway settings from environment variables. Every
// setting changes infrastructure only, never protocol behaviour:
//
//	OCPP_QUEUE_URL               Redis or Valkey server. Required.
//	OCPP_GATEWAY_ID              Node name on the queue. Default: host name.
//	OCPP_STATION_LISTEN_ADDRESS  Where stations connect. Default ":9000".
//	OCPP_STATION_TLS_LISTEN_ADDRESS
//	                             Second address, for wss only. Optional.
//	OCPP_TLS_CERT_FILE           PEM certificate chains. Turns on wss.
//	OCPP_TLS_KEY_FILE            PEM private key of each one.
//	OCPP_TLS_CERT_DIR            Folder with a certificate per host name.
//	OCPP_STATION_DOMAIN          Domain whose subdomains are the operators.
//	OCPP_STATION_CA_FILE         PEM bundle of trusted station CAs.
//	OCPP_STATION_CRL_FILE        PEM revocation lists of these CAs.
//	OCPP_LOG_LEVEL               debug, info, warn or error. Default info.
//	OCPP_TELEMETRY_ENDPOINT      Base URL of an OTLP/HTTP collector. Optional.
//
// [Settings.TLSConfig] turns the TLS settings into the configuration of the
// station listener.
//
// # Telemetry
//
// Package telemetry sets up the traces, metrics and logs of the gateway and
// the core with OpenTelemetry. Package traceparent carries the trace of a
// message through the queue.
//
// # Status
//
// The program cmd/ocpp-gateway joins package server to the queue. Redis and
// Valkey are the first queue servers; other ones come as drivers of ocppqueue.
//
// [ADR 0049]: https://github.com/evcorehq/ocpp/blob/main/docs/adr/0049-small-install-in-one-program.md
package ocppgateway
