//go:build !functional && !integration

package postgres_test

import (
	"errors"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocpp-gateway/queue/postgres"
)

func TestNewGateway_NeedsNode(t *testing.T) {
	t.Parallel()

	_, err := postgres.NewGateway(nil, "")
	if !errors.Is(err, queue.ErrInvalidNode) {
		t.Errorf("NewGateway with no node: got %v, want ErrInvalidNode", err)
	}
}
