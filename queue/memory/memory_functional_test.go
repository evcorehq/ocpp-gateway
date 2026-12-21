//go:build !unit && !integration

package memory_test

import (
	"errors"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/memory"
	"github.com/evcorehq/ocpp-gateway/queue/queuetest"
)

// TestBroker checks the rules of package queue on the in-memory backend.
func TestBroker(t *testing.T) {
	t.Parallel()

	queuetest.Run(t, func(*testing.T) queuetest.Backend {
		broker := memory.NewBroker()

		return queuetest.Backend{
			Core: func(*testing.T) queue.Core { return broker.Core() },
			Gateway: func(t *testing.T, node string) queue.Gateway {
				t.Helper()

				end, err := broker.Gateway(node)
				if err != nil {
					t.Fatalf("Gateway: %v", err)
				}

				return end
			},
		}
	})
}

// TestBroker_GatewayNeedsNode: a gateway end is bound to a named node.
func TestBroker_GatewayNeedsNode(t *testing.T) {
	t.Parallel()

	_, err := memory.NewBroker().Gateway("")
	if !errors.Is(err, queue.ErrInvalidNode) {
		t.Errorf("Gateway(\"\"): got %v, want ErrInvalidNode", err)
	}
}
