// Package queuetest checks that a backend of the queue port keeps the rules
// of package queue.
//
// A backend's own tests call [Run] with a function that opens a fresh, empty
// queue for each check:
//
//	func TestBroker(t *testing.T) {
//		queuetest.Run(t, func(t *testing.T) queuetest.Backend {
//			broker := memory.NewBroker()
//
//			return queuetest.Backend{...}
//		})
//	}
//
// Redelivery after a receiver dies depends on how the backend learns of the
// death, so each backend tests it itself.
package queuetest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
)

const (
	// waitTime bounds every call that must succeed.
	waitTime = 10 * time.Second
	// quietTime is how long a call that must find nothing waits.
	quietTime = 200 * time.Millisecond
	// perStation is how many messages each station sends in the order
	// check.
	perStation = 20
	// stations is how many stations publish in the order check.
	stations = 4
	// receivers is how many receivers drain the queue in the order check.
	receivers = 4
	// busyStations is how many stations the starvation check holds in
	// flight: more than a backend reads in one batch (32 for PostgreSQL).
	busyStations = 40
	// staleAge is an age no fresh beat reaches.
	staleAge = time.Hour
	// odd tells apart the messages whose identity is in lower case.
	odd = 2
	// none is zero: no message left, no backlog.
	none = 0
	// two is the backlog of the backlog check.
	two = 2

	nodeA     = "gateway-a"
	nodeB     = "gateway-b"
	bootOne   = "boot-1"
	bootTwo   = "boot-2"
	stationID = "CP-1"
	frame     = "frame"

	unlockFailed = "unlock: %v"
)

// Backend is one fresh, empty queue, opened at its ends.
type Backend struct {
	// Core opens the core end.
	Core func(t *testing.T) queue.Core
	// Gateway opens the end of the gateway node named node.
	Gateway func(t *testing.T, node string) queue.Gateway
}

// Run runs every check against the backend that open returns. Each check
// calls open once and runs in parallel with the others.
func Run(t *testing.T, open func(t *testing.T) Backend) {
	t.Helper()

	checks := []struct {
		check func(t *testing.T, backend Backend)
		name  string
	}{
		{name: "GatewayToCore", check: checkGatewayToCore},
		{name: "CoreToGatewayNode", check: checkCoreToGatewayNode},
		{name: "OrderPerStation", check: checkOrderPerStation},
		{name: "OrderAcrossNodes", check: checkOrderAcrossNodes},
		{name: "NoStarvation", check: checkNoStarvation},
		{name: "ReleaseRedelivers", check: checkReleaseRedelivers},
		{name: "LockStation", check: checkLockStation},
		{name: "LockWaitsForDelivery", check: checkLockWaitsForDelivery},
		{name: "LockAroundSend", check: checkLockAroundSend},
		{name: "InvalidMessage", check: checkInvalidMessage},
		{name: "SettleOnce", check: checkSettleOnce},
		{name: "FailedAckRedelivers", check: checkFailedAckRedelivers},
		{name: "ContextEnds", check: checkContextEnds},
		{name: "NodeLiveness", check: checkNodeLiveness},
		{name: "NewBootDropsMessages", check: checkNewBootDropsMessages},
		{name: "Backlog", check: checkBacklog},
	}

	for _, each := range checks {
		t.Run(each.name, func(t *testing.T) {
			t.Parallel()
			each.check(t, open(t))
		})
	}
}

func checkGatewayToCore(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)
	publish(t, gateway, message(stationID, "", frame))

	core := backend.Core(t)
	delivery := receive(t, core)
	expectMessage(t, delivery.Message(), message(stationID, nodeA, frame))
	ack(t, delivery)
	expectEmpty(t, core)
	expectEmpty(t, gateway)
}

func checkCoreToGatewayNode(t *testing.T, backend Backend) {
	t.Helper()

	gatewayA := backend.Gateway(t, nodeA)
	gatewayB := backend.Gateway(t, nodeB)
	want := message(stationID, nodeB, "send")
	publish(t, backend.Core(t), want)

	expectEmpty(t, gatewayA)
	expectEmpty(t, backend.Core(t))

	delivery := receive(t, gatewayB)
	expectMessage(t, delivery.Message(), want)
	ack(t, delivery)
}

// checkOrderPerStation publishes from several stations at once, with the
// identity in changing case, and drains with several receivers. Each
// station's messages must arrive in order, one at a time, with a growing
// sequence number.
func checkOrderPerStation(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)

	var publishers sync.WaitGroup

	for station := range stations {
		publishers.Go(func() { publishStation(t, gateway, station) })
	}

	publishers.Wait()

	got := drain(t, backend.Core(t), stations*perStation)
	want := make([]string, perStation)

	for seq := range perStation {
		want[seq] = strconv.Itoa(seq)
	}

	for station := range stations {
		key := "cp-" + strconv.Itoa(station)
		if !slices.Equal(got[key], want) {
			t.Errorf("station %s got %v, want %v", key, got[key], want)
		}
	}
}

// publishStation publishes the messages of one station in order, its
// identity in upper case on even and in lower case on odd messages.
func publishStation(t *testing.T, gateway queue.Queue, station int) {
	t.Helper()

	for seq := range perStation {
		identity := "CP-" + strconv.Itoa(station)
		if seq%odd != none {
			identity = "cp-" + strconv.Itoa(station)
		}

		err := gateway.Publish(
			t.Context(),
			message(identity, "", strconv.Itoa(seq)),
		)
		if err != nil {
			t.Errorf("Publish: %v", err)
		}
	}
}

// drainer records what several receivers get at once.
type drainer struct {
	got      map[string][]string
	inFlight map[string]bool
	lastSeq  map[string]int64
	cancel   context.CancelFunc
	t        *testing.T
	left     int
	mu       sync.Mutex
}

// drain receives count messages with several receivers at once. It fails
// the test when two messages of one station are in flight together, or
// when a station's sequence does not grow. It returns the bodies per
// station key, in the order received.
func drain(
	t *testing.T,
	core queue.Queue,
	count int,
) map[string][]string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	state := &drainer{
		got:      map[string][]string{},
		inFlight: map[string]bool{},
		lastSeq:  map[string]int64{},
		cancel:   cancel,
		t:        t,
		left:     count,
		mu:       sync.Mutex{},
	}

	var workers sync.WaitGroup

	for range receivers {
		workers.Go(func() { state.receive(ctx, core) })
	}

	workers.Wait()

	if state.left != none {
		t.Fatalf("%d of %d messages never arrived", state.left, count)
	}

	return state.got
}

// receive takes messages until ctx ends.
func (d *drainer) receive(ctx context.Context, core queue.Queue) {
	for {
		delivery, err := core.Receive(ctx)
		if err != nil {
			return
		}

		msg := delivery.Message()
		key := queue.StationKey(msg.StationID)

		d.begin(key, delivery.Seq())
		time.Sleep(time.Millisecond)

		done := d.end(key, string(msg.Body))

		err = delivery.Ack(ctx)
		if err != nil {
			d.t.Errorf("Ack: %v", err)
		}

		if done {
			d.cancel()
		}
	}
}

func (d *drainer) begin(key string, seq int64) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.inFlight[key] {
		d.t.Errorf("two messages of %s in flight", key)
	}

	if seq <= d.lastSeq[key] {
		d.t.Errorf("station %s: seq %d after %d", key, seq, d.lastSeq[key])
	}

	d.inFlight[key] = true
	d.lastSeq[key] = seq
}

// end records body and reports whether every message arrived.
func (d *drainer) end(key, body string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.inFlight[key] = false
	d.got[key] = append(d.got[key], body)
	d.left--

	return d.left == none
}

// checkOrderAcrossNodes: two nodes publish for one station, one after the
// other. The core gets them in publish order, one at a time.
func checkOrderAcrossNodes(t *testing.T, backend Backend) {
	t.Helper()

	publish(t, backend.Gateway(t, nodeA), message(stationID, "", "closed"))
	publish(t, backend.Gateway(t, nodeB), message(stationID, "", "connect"))

	core := backend.Core(t)
	first := receive(t, core)
	expectEmpty(t, core)
	ack(t, first)

	second := receive(t, core)
	ack(t, second)

	if first.Message().Node != nodeA || second.Message().Node != nodeB {
		t.Errorf(
			"got nodes %s then %s, want %s then %s",
			first.Message().Node, second.Message().Node, nodeA, nodeB,
		)
	}
}

// checkNoStarvation: many stations are in flight at once, for example each
// waiting on the Decider. A message of one more station is still
// delivered.
func checkNoStarvation(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)
	core := backend.Core(t)
	held := make([]queue.Delivery, none, busyStations)

	for station := range busyStations {
		publish(t, gateway, message("busy-"+strconv.Itoa(station), "", frame))
	}

	for range busyStations {
		held = append(held, receive(t, core))
	}

	publish(t, gateway, message(stationID, "", "late"))

	late := receive(t, core)
	if string(late.Message().Body) != "late" {
		t.Errorf("got %s, want late", late.Message().Body)
	}

	ack(t, late)

	for _, delivery := range held {
		ack(t, delivery)
	}
}

func checkReleaseRedelivers(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)
	core := backend.Core(t)

	publish(t, gateway, message(stationID, "", "first"))
	publish(t, gateway, message(stationID, "", "second"))

	delivery := receive(t, core)

	err := delivery.Release(t.Context())
	if err != nil {
		t.Fatalf("Release: %v", err)
	}

	again := receive(t, core)
	if string(again.Message().Body) != "first" ||
		again.Seq() != delivery.Seq() {
		t.Fatalf(
			"after Release got %s seq %d, want first seq %d",
			again.Message().Body, again.Seq(), delivery.Seq(),
		)
	}

	ack(t, again)

	last := receive(t, core)
	if string(last.Message().Body) != "second" {
		t.Fatalf("got %s, want second", last.Message().Body)
	}

	ack(t, last)
}

// checkLockStation: while the Command API holds a station, the core end
// delivers none of its messages. The lock ignores case.
func checkLockStation(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	unlock := lockStation(t, core, "cp-1")

	publish(t, backend.Gateway(t, nodeA), message(stationID, "", frame))
	expectEmpty(t, core)

	err := unlock(t.Context())
	if err != nil {
		t.Fatalf(unlockFailed, err)
	}

	ack(t, receive(t, core))
}

// checkLockWaitsForDelivery: LockStation waits while a message of the
// station is in flight.
func checkLockWaitsForDelivery(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	publish(t, backend.Gateway(t, nodeA), message(stationID, "", frame))

	delivery := receive(t, core)

	ctx, cancel := context.WithTimeout(t.Context(), quietTime)
	defer cancel()

	_, err := core.LockStation(ctx, stationID)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("LockStation during a delivery: got %v, want a timeout", err)
	}

	ack(t, delivery)

	unlock := lockStation(t, core, stationID)

	ctx, cancel = context.WithTimeout(t.Context(), quietTime)
	defer cancel()

	_, err = core.LockStation(ctx, stationID)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second LockStation: got %v, want a timeout", err)
	}

	err = unlock(t.Context())
	if err != nil {
		t.Fatalf(unlockFailed, err)
	}
}

// checkLockAroundSend shows how the Command API uses the lock: it holds it
// only while it publishes the CALL, and the station's answer reaches the
// core once it unlocked.
func checkLockAroundSend(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	gateway := backend.Gateway(t, nodeA)

	unlock := lockStation(t, core, stationID)
	publish(t, core, message(stationID, nodeA, "call"))

	err := unlock(t.Context())
	if err != nil {
		t.Fatalf(unlockFailed, err)
	}

	call := receive(t, gateway)
	ack(t, call)
	publish(t, gateway, message(stationID, "", "callresult"))

	answer := receive(t, core)
	if string(answer.Message().Body) != "callresult" {
		t.Errorf("got %s, want callresult", answer.Message().Body)
	}

	ack(t, answer)
}

func checkInvalidMessage(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)
	core := backend.Core(t)
	cases := []struct {
		end  queue.Queue
		name string
		msg  queue.Message
	}{
		{
			name: "empty station",
			end:  gateway,
			msg:  message("", "", frame),
		},
		{
			name: "other node",
			end:  gateway,
			msg:  message(stationID, nodeB, frame),
		},
		{
			name: "core without node",
			end:  core,
			msg:  message(stationID, "", frame),
		},
	}

	for _, each := range cases {
		err := each.end.Publish(t.Context(), each.msg)
		if !errors.Is(err, queue.ErrInvalidMessage) {
			t.Errorf("%s: got %v, want ErrInvalidMessage", each.name, err)
		}
	}
}

func checkSettleOnce(t *testing.T, backend Backend) {
	t.Helper()

	publish(t, backend.Gateway(t, nodeA), message(stationID, "", frame))

	delivery := receive(t, backend.Core(t))
	ack(t, delivery)

	err := delivery.Ack(t.Context())
	if !errors.Is(err, queue.ErrSettled) {
		t.Errorf("second Ack: got %v, want ErrSettled", err)
	}

	err = delivery.Release(t.Context())
	if !errors.Is(err, queue.ErrSettled) {
		t.Errorf("Release after Ack: got %v, want ErrSettled", err)
	}
}

// checkFailedAckRedelivers: an Ack that fails leaves the message on the
// queue.
func checkFailedAckRedelivers(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	publish(t, backend.Gateway(t, nodeA), message(stationID, "", frame))

	delivery := receive(t, core)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := delivery.Ack(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Ack with an ended context: got %v, want Canceled", err)
	}

	again := receive(t, core)
	if again.Seq() != delivery.Seq() {
		t.Errorf("got seq %d, want %d again", again.Seq(), delivery.Seq())
	}

	ack(t, again)
}

func checkContextEnds(t *testing.T, backend Backend) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	core := backend.Core(t)
	gateway := backend.Gateway(t, nodeA)

	_, receiveErr := core.Receive(ctx)
	_, lockErr := core.LockStation(ctx, stationID)
	_, nodesErr := core.Nodes(ctx)
	_, backlogErr := gateway.Backlog(ctx, stationID)
	errs := map[string]error{
		"Receive":     receiveErr,
		"Publish":     gateway.Publish(ctx, message(stationID, "", frame)),
		"LockStation": lockErr,
		"Nodes":       nodesErr,
		"Forget":      core.Forget(ctx, nodeA),
		"Beat":        gateway.Beat(ctx, bootOne),
		"Backlog":     backlogErr,
	}

	for name, err := range errs {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got %v, want context.Canceled", name, err)
		}
	}
}

func checkNodeLiveness(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	gatewayA := backend.Gateway(t, nodeA)

	beat(t, gatewayA, bootOne)
	beat(t, backend.Gateway(t, nodeB), bootTwo)

	err := gatewayA.Beat(t.Context(), "")
	if !errors.Is(err, queue.ErrInvalidNode) {
		t.Errorf("Beat with no boot id: got %v, want ErrInvalidNode", err)
	}

	expectNodes(t, core, map[string]string{nodeA: bootOne, nodeB: bootTwo})
	publish(t, core, message(stationID, nodeA, "send"))

	err = core.Forget(t.Context(), nodeA)
	if err != nil {
		t.Fatalf("Forget: %v", err)
	}

	expectNodes(t, core, map[string]string{nodeB: bootTwo})
	expectEmpty(t, gatewayA)

	err = core.Forget(t.Context(), "unknown")
	if err != nil {
		t.Errorf("Forget of an unknown node: %v", err)
	}
}

// checkNewBootDropsMessages: a node that restarts gets none of the messages
// the core sent to its earlier boot (ADR 0030 section 5).
func checkNewBootDropsMessages(t *testing.T, backend Backend) {
	t.Helper()

	core := backend.Core(t)
	gateway := backend.Gateway(t, nodeA)

	beat(t, gateway, bootOne)
	publish(t, core, message(stationID, nodeA, "old"))
	beat(t, gateway, bootTwo)
	publish(t, core, message(stationID, nodeA, "new"))

	delivery := receive(t, gateway)
	if string(delivery.Message().Body) != "new" {
		t.Errorf("got %s, want new", delivery.Message().Body)
	}

	ack(t, delivery)
	beat(t, gateway, bootTwo)
	publish(t, core, message(stationID, nodeA, "kept"))
	beat(t, gateway, bootTwo)
	ack(t, receive(t, gateway))
}

func checkBacklog(t *testing.T, backend Backend) {
	t.Helper()

	gateway := backend.Gateway(t, nodeA)
	publish(t, gateway, message(stationID, "", "abc"))
	publish(t, gateway, message("cp-1", "", "de"))
	publish(t, gateway, message("CP-2", "", "other"))
	publish(t, backend.Gateway(t, nodeB), message(stationID, "", "b"))

	got := backlog(t, gateway, stationID)
	if got.Messages != two || got.Bytes != int64(len("abcde")) ||
		got.Oldest < none || got.Oldest > staleAge {
		t.Errorf("Backlog = %+v, want 2 messages of 5 bytes", got)
	}

	core := backend.Core(t)
	ack(t, receive(t, core))
	ack(t, receive(t, core))
	ack(t, receive(t, core))
	ack(t, receive(t, core))

	got = backlog(t, gateway, stationID)
	if got != (queue.Backlog{Messages: none, Bytes: none, Oldest: none}) {
		t.Errorf("Backlog after the core took all = %+v, want none", got)
	}
}

func message(station, node, body string) queue.Message {
	return queue.Message{StationID: station, Node: node, Body: []byte(body)}
}

func publish(t *testing.T, end queue.Queue, msg queue.Message) {
	t.Helper()

	err := end.Publish(t.Context(), msg)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

//nolint:ireturn // The port hands out a queue.Delivery.
func receive(t *testing.T, end queue.Queue) queue.Delivery {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	delivery, err := end.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}

	return delivery
}

func ack(t *testing.T, delivery queue.Delivery) {
	t.Helper()

	err := delivery.Ack(t.Context())
	if err != nil {
		t.Errorf("Ack: %v", err)
	}
}

func lockStation(
	t *testing.T,
	core queue.Core,
	station string,
) func(context.Context) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	unlock, err := core.LockStation(ctx, station)
	if err != nil {
		t.Fatalf("LockStation: %v", err)
	}

	return unlock
}

func beat(t *testing.T, gateway queue.Gateway, boot string) {
	t.Helper()

	err := gateway.Beat(t.Context(), boot)
	if err != nil {
		t.Fatalf("Beat: %v", err)
	}
}

func backlog(
	t *testing.T,
	gateway queue.Gateway,
	station string,
) queue.Backlog {
	t.Helper()

	got, err := gateway.Backlog(t.Context(), station)
	if err != nil {
		t.Fatalf("Backlog: %v", err)
	}

	return got
}

func expectNodes(t *testing.T, core queue.Core, want map[string]string) {
	t.Helper()

	nodes, err := core.Nodes(t.Context())
	if err != nil {
		t.Fatalf("Nodes: %v", err)
	}

	got := map[string]string{}

	for _, node := range nodes {
		got[node.ID] = node.Boot

		if node.Age < none || node.Age > staleAge {
			t.Errorf("node %s has age %v", node.ID, node.Age)
		}
	}

	if !maps.Equal(got, want) {
		t.Errorf("Nodes = %v, want %v", got, want)
	}
}

func expectEmpty(t *testing.T, end queue.Queue) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), quietTime)
	defer cancel()

	delivery, err := end.Receive(ctx)
	if err == nil {
		t.Errorf("Receive: got %+v, want no message", delivery.Message())

		_ = delivery.Release(t.Context())
	}
}

func expectMessage(t *testing.T, got, want queue.Message) {
	t.Helper()

	if got.StationID != want.StationID || got.Node != want.Node ||
		string(got.Body) != string(want.Body) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}
