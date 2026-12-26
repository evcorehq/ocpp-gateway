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
// operator and the identity of the station. Every message on the queue is one
// message of the gateway contract: Connect, ConnectResult, Frame, Send, Closed
// and Close. Package queue is that port, shared by the gateway and the core;
// queue/memory and queue/postgres are its in-memory and PostgreSQL backends.
// PostgreSQL carries the queue by default; NATS JetStream or Kafka take over
// when [Settings.QueueURL] is set.
//
// # Settings
//
// [LoadSettings] reads the gateway settings from environment variables. Every
// setting changes infrastructure only, never protocol behaviour:
//
//	OCPP_DATABASE_URL            PostgreSQL 19 or later. Required.
//	OCPP_QUEUE_URL               NATS JetStream or Kafka. Empty: PostgreSQL.
//	OCPP_GATEWAY_ID              Node name on the queue. Default: host name.
//	OCPP_STATION_LISTEN_ADDRESS  Where stations connect. Default ":9000".
//	OCPP_TLS_CERT_FILE           PEM certificate chains. Turns on wss.
//	OCPP_TLS_KEY_FILE            PEM private key of each one.
//	OCPP_TLS_CERT_DIR            Folder with a certificate per host name.
//	OCPP_STATION_DOMAIN          Domain whose subdomains are the operators.
//	OCPP_STATION_CA_FILE         PEM bundle of trusted station CAs.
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
// The program cmd/ocpp-gateway joins package relay to the PostgreSQL queue
// (package queue/postgres). NATS JetStream and Kafka, named by
// OCPP_QUEUE_URL, come later; until then the program refuses that setting.
package ocppgateway
