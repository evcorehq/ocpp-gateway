//go:build !unit && !functional

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/postgres"
	"github.com/evcorehq/ocpp-gateway/queue/queuetest"
	"github.com/evcorehq/testkit/testdb"
)

const (
	waitTime  = 10 * time.Second
	nodeA     = "gateway-a"
	stationID = "CP-1"

	newGatewayFailed = "NewGateway: %v"
)

// TestQueue checks the rules of package queue on PostgreSQL.
func TestQueue(t *testing.T) {
	t.Parallel()

	queuetest.Run(t, func(t *testing.T) queuetest.Backend {
		t.Helper()

		database := testdb.Pool(t)

		return queuetest.Backend{
			Core: func(*testing.T) queue.Core {
				return postgres.NewCore(database)
			},
			Gateway: func(t *testing.T, node string) queue.Gateway {
				t.Helper()

				end, err := postgres.NewGateway(database, node)
				if err != nil {
					t.Fatalf(newGatewayFailed, err)
				}

				return end
			},
		}
	})
}

// TestReceive_DeadConsumerHandsOver: a core instance takes a message and
// dies before it acknowledges. PostgreSQL ends its transaction, the
// station's lock is free, and the next core instance gets the same message
// (ADR 0030 section 7, at least once).
func TestReceive_DeadConsumerHandsOver(t *testing.T) {
	t.Parallel()

	database := testdb.Pool(t)

	gateway, err := postgres.NewGateway(database, nodeA)
	if err != nil {
		t.Fatalf(newGatewayFailed, err)
	}

	err = gateway.Publish(t.Context(), queue.Message{
		StationID: stationID, Node: "", Body: []byte("frame"),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	core := postgres.NewCore(database)
	first := receive(t, core)

	// The connection of the first consumer dies.
	_, err = database.ExecContext(t.Context(),
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE datname = current_database()
		AND state = 'idle in transaction'
		AND pid <> pg_backend_pid()`,
	)
	if err != nil {
		t.Fatalf("terminate the first consumer: %v", err)
	}

	second := receive(t, core)
	if second.Seq() != first.Seq() {
		t.Errorf("got seq %d, want %d again", second.Seq(), first.Seq())
	}

	err = first.Ack(t.Context())
	if err == nil {
		t.Error("Ack of the dead consumer: got nil, want an error")
	}

	err = second.Ack(t.Context())
	if err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

//nolint:ireturn // The port hands out a queue.Delivery.
func receive(t *testing.T, core queue.Queue) queue.Delivery {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	delivery, err := core.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}

	return delivery
}

// TestClosedDatabase: every call reports a database that is gone.
func TestClosedDatabase(t *testing.T) {
	t.Parallel()

	database := testdb.Pool(t)
	core := postgres.NewCore(database)

	gateway, err := postgres.NewGateway(database, nodeA)
	if err != nil {
		t.Fatalf(newGatewayFailed, err)
	}

	err = database.Close()
	if err != nil {
		t.Fatalf("Close: %v", err)
	}

	ctx := t.Context()
	_, receiveErr := core.Receive(ctx)
	_, gatewayReceiveErr := gateway.Receive(ctx)
	_, lockErr := core.LockStation(ctx, stationID)
	_, nodesErr := core.Nodes(ctx)
	_, backlogErr := gateway.Backlog(ctx, stationID)
	errs := map[string]error{
		"Receive":         receiveErr,
		"Gateway.Receive": gatewayReceiveErr,
		"Publish": gateway.Publish(ctx, queue.Message{
			StationID: stationID, Node: "", Body: nil,
		}),
		"LockStation": lockErr,
		"Nodes":       nodesErr,
		"Forget":      core.Forget(ctx, nodeA),
		"Beat":        gateway.Beat(ctx, "boot-1"),
		"Backlog":     backlogErr,
	}

	for name, err := range errs {
		if err == nil {
			t.Errorf("%s on a closed database: got nil, want an error", name)
		}
	}
}
