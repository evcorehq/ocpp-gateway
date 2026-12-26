//go:build !functional && !integration

package queue_test

import (
	"errors"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue"
)

const (
	node    = "gateway-a"
	station = "CP-1"
)

func TestStationKey_IgnoresCase(t *testing.T) {
	t.Parallel()

	// docs/adr/0027 of evcorehq/ocpp: the identity is compared without
	// regard to case.
	if queue.StationKey("CP-1") != queue.StationKey("cp-1") {
		t.Error("CP-1 and cp-1 have different keys")
	}
}

// Two operators can use the same identity (docs/adr/0040 of evcorehq/ocpp).
func TestStationID_NamesTheOperator(t *testing.T) {
	t.Parallel()

	if got := queue.StationID("energia-sur", station); got !=
		"energia-sur/CP-1" {
		t.Errorf("StationID = %q", got)
	}

	if queue.StationID("", station) !=
		queue.StationID(queue.DefaultOperator, station) {
		t.Error("an empty operator is not the default one")
	}
}

func TestCheck_GatewayEndFillsNode(t *testing.T) {
	t.Parallel()

	got, err := queue.Check(
		queue.Message{StationID: station, Node: "", Body: nil},
		node,
	)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}

	if got.Node != node {
		t.Errorf("Node = %q, want %q", got.Node, node)
	}
}

func TestCheck_CoreEndKeepsNode(t *testing.T) {
	t.Parallel()

	got, err := queue.Check(
		queue.Message{StationID: station, Node: node, Body: nil},
		"",
	)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}

	if got.Node != node {
		t.Errorf("Node = %q, want %q", got.Node, node)
	}
}

func TestCheck_Invalid(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		end  string
		msg  queue.Message
	}{
		{
			name: "empty station",
			end:  node,
			msg: queue.Message{
				StationID: "", Node: "", Body: nil,
			},
		},
		{
			name: "core end without node",
			end:  "",
			msg: queue.Message{
				StationID: station, Node: "", Body: nil,
			},
		},
		{
			name: "gateway end with another node",
			end:  node,
			msg: queue.Message{
				StationID: station, Node: "gateway-b", Body: nil,
			},
		},
	}

	for _, each := range cases {
		t.Run(each.name, func(t *testing.T) {
			t.Parallel()

			_, err := queue.Check(each.msg, each.end)
			if !errors.Is(err, queue.ErrInvalidMessage) {
				t.Errorf("got %v, want ErrInvalidMessage", err)
			}
		})
	}
}
