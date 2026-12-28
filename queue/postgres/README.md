# postgres

```go
import "github.com/evcorehq/ocpp-gateway/queue/postgres"
```

Package postgres is the PostgreSQL backend of the queue port, the default queue
of the engine (ADR 0011, 0018 and 0030 of github.com/evcorehq/ocpp).

It keeps the rules of package queue with two tables of the shared data model
(ADR 0027): queue_message and queue_node. The migrations that create them are
[Migrations]. The core runs them on start with golang-migrate (ADR 0031 of
evcorehq/ocpp); any tool that reads files named NNNN_name.up.sql can run them
too.

The package reference also explains:

- [Getting started](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#hdr-Getting_started)
- [How it keeps the rules](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#hdr-How_it_keeps_the_rules)
- [Polling](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#hdr-Polling)

## Reference

| Name | What it is |
| --- | --- |
| [`Migrations`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#Migrations) | Migrations returns the migration files that create the queue's tables, one file per migration at the root. |
| [`Core`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#Core) | Core is the core end of the queue. |
| [`NewCore`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#NewCore) | NewCore opens the core end on db. |
| [`Gateway`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#Gateway) | Gateway is the end of one gateway node. |
| [`NewGateway`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#NewGateway) | NewGateway opens the end of the gateway node named node on db. |
| [`MigrationName`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#MigrationName) | MigrationName identifies the queue's migrations: the core keeps their version in the table migration_queue. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres).
This package is part of [`ocpp-gateway`](../../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._

[Migrations]: https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/queue/postgres#Migrations
