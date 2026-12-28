# ocpp-gateway

```sh
go install github.com/evcorehq/ocpp-gateway/cmd/ocpp-gateway@latest
```

Command ocpp-gateway is the OCPP-J gateway program. It holds the WebSocket
connections of the charging stations and moves their text frames to the core
through the queue, unread ([ADR
0030](https://github.com/evcorehq/ocpp/blob/main/docs/adr/0030-gateway-link-recovery-and-contract.md)
of github.com/evcorehq/ocpp).

It reads its settings from environment variables; package ocppgateway lists
them. The queue runs on the server of OCPP_QUEUE_URL, Redis or Valkey. The
gateway uses no database.

On start the gateway beats on the queue and opens the station listener only
after the first beat, so a station never connects to a node that cannot reach
the queue. On SIGINT or SIGTERM it stops taking stations, closes every socket
with 1001 Going Away, publishes Closed for each, and exits within 10 seconds.
With a telemetry collector that does not answer, it takes up to 3 seconds more
to send the last data.

This package is part of [`ocpp-gateway`](../../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._
