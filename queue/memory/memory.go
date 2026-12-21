// Package memory is an in-memory backend of the queue port.
//
// It keeps the rules of package queue inside one process: order per
// station, one consumer per station at a time, at least once, and a
// sequence number per message. Use it in tests and in programs that run the
// gateway and the core in one process. Messages live only as long as the
// [Broker].
package memory

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
)

// coreEnd is the node name of the core end.
const coreEnd = ""

// zero starts the sequence, and is an empty backlog.
const zero = 0

// entry is one message on the broker.
type entry struct {
	published time.Time
	// to is the receiving end: coreEnd or a gateway node id.
	to string
	// key orders and locks the entry at its receiving end.
	key string
	msg queue.Message
	seq int64
	// inFlight is true while a receiver holds the entry.
	inFlight bool
}

// beat is the last beat of a gateway node.
type beat struct {
	at   time.Time
	boot string
}

// Broker holds the messages of both directions, the station locks and the
// node beats. The ends it opens share them. Use [NewBroker].
type Broker struct {
	beats map[string]beat
	// locked holds the station keys that LockStation holds.
	locked map[string]bool
	// wake is closed and replaced whenever a station may have become free.
	wake    chan struct{}
	entries []*entry
	seq     int64
	mu      sync.Mutex
}

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{
		beats:   map[string]beat{},
		locked:  map[string]bool{},
		wake:    make(chan struct{}),
		entries: nil,
		seq:     zero,
		mu:      sync.Mutex{},
	}
}

// end is what both ends share: Publish and Receive.
type end struct {
	broker *Broker
	// node is coreEnd at the core end, else the gateway node id.
	node string
}

// Core is the core end of a broker. It implements [queue.Core].
type Core struct {
	end
}

// Gateway is the end of one gateway node. It implements [queue.Gateway].
type Gateway struct {
	end
}

// Core opens the core end.
func (b *Broker) Core() *Core {
	return &Core{end: end{broker: b, node: coreEnd}}
}

// Gateway opens the end of the gateway node named node. An empty node gives
// an error that wraps [queue.ErrInvalidNode].
func (b *Broker) Gateway(node string) (*Gateway, error) {
	if node == coreEnd {
		return nil, fmt.Errorf("memory: %w", queue.ErrInvalidNode)
	}

	return &Gateway{end: end{broker: b, node: node}}, nil
}

// Publish puts msg on the broker for the other end. See [queue.Queue].
func (e *end) Publish(ctx context.Context, msg queue.Message) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("memory publish: %w", err)
	}

	msg, err = queue.Check(msg, e.node)
	if err != nil {
		return fmt.Errorf("memory publish: %w", err)
	}

	msg.Body = slices.Clone(msg.Body)
	added := &entry{
		published: time.Now(),
		to:        coreEnd,
		key:       queue.StationKey(msg.StationID),
		msg:       msg,
		seq:       zero,
		inFlight:  false,
	}

	if e.node == coreEnd {
		added.to = msg.Node
		added.key = msg.Node + "\x00" + added.key
	}

	e.broker.add(added)

	return nil
}

// Receive waits for the next message for this end. See [queue.Queue].
//
//nolint:ireturn // The port hands out a queue.Delivery.
func (e *end) Receive(ctx context.Context) (queue.Delivery, error) {
	for {
		found, wake := e.broker.next(e.node)
		if found != nil {
			return &delivery{
				broker:  e.broker,
				entry:   found,
				settled: false,
				mu:      sync.Mutex{},
			}, nil
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("memory receive: %w", ctx.Err())
		case <-wake:
		}
	}
}

// LockStation holds the station at the core end. See [queue.Core].
func (c *Core) LockStation(
	ctx context.Context,
	stationID string,
) (func(context.Context) error, error) {
	key := queue.StationKey(stationID)

	for {
		err := ctx.Err()
		if err != nil {
			return nil, fmt.Errorf("memory lock station: %w", err)
		}

		wake := c.broker.lock(key)
		if wake == nil {
			return c.broker.unlocker(key), nil
		}

		select {
		case <-ctx.Done():
		case <-wake:
		}
	}
}

// Nodes returns every gateway node that has beaten. See [queue.Core].
func (c *Core) Nodes(ctx context.Context) ([]queue.Node, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("memory nodes: %w", err)
	}

	broker := c.broker

	broker.mu.Lock()
	defer broker.mu.Unlock()

	nodes := make([]queue.Node, zero, len(broker.beats))

	for node, last := range broker.beats {
		nodes = append(nodes, queue.Node{
			ID: node, Boot: last.boot, Age: time.Since(last.at),
		})
	}

	return nodes, nil
}

// Forget removes node and every message still waiting for it. See
// [queue.Core].
func (c *Core) Forget(ctx context.Context, node string) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("memory forget: %w", err)
	}

	broker := c.broker

	broker.mu.Lock()
	defer broker.mu.Unlock()

	delete(broker.beats, node)
	broker.dropFor(node)

	return nil
}

// Beat records that the node is alive. See [queue.Gateway].
func (g *Gateway) Beat(ctx context.Context, boot string) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("memory beat: %w", err)
	}

	if boot == "" {
		return fmt.Errorf(
			"memory beat: %w: empty boot id",
			queue.ErrInvalidNode,
		)
	}

	broker := g.broker

	broker.mu.Lock()
	defer broker.mu.Unlock()

	if broker.beats[g.node].boot != boot {
		broker.dropFor(g.node)
	}

	broker.beats[g.node] = beat{at: time.Now(), boot: boot}

	return nil
}

// Backlog reports what the station has waiting for the core. See
// [queue.Gateway].
func (g *Gateway) Backlog(
	ctx context.Context,
	stationID string,
) (queue.Backlog, error) {
	err := ctx.Err()
	if err != nil {
		return queue.Backlog{}, fmt.Errorf("memory backlog: %w", err)
	}

	key := queue.StationKey(stationID)
	broker := g.broker

	broker.mu.Lock()
	defer broker.mu.Unlock()

	backlog := queue.Backlog{Messages: zero, Bytes: zero, Oldest: zero}

	for _, held := range broker.entries {
		if held.to != coreEnd || held.key != key || held.msg.Node != g.node {
			continue
		}

		backlog.Messages++
		backlog.Bytes += int64(len(held.msg.Body))
		backlog.Oldest = max(backlog.Oldest, time.Since(held.published))
	}

	return backlog, nil
}

// add numbers added and appends it.
func (b *Broker) add(added *entry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.seq++
	added.seq = b.seq
	b.entries = append(b.entries, added)
	b.signal()
}

// next marks and returns the first entry for the end receiver whose key is
// free, or nil and a channel that closes when that may change.
func (b *Broker) next(receiver string) (*entry, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()

	blocked := map[string]bool{}

	for _, held := range b.entries {
		if held.to != receiver || blocked[held.key] {
			continue
		}

		if b.busy(held) {
			blocked[held.key] = true

			continue
		}

		held.inFlight = true

		return held, nil
	}

	return nil, b.wake
}

// busy reports whether held must wait: it is in flight, or its station is
// locked at the core end. The caller holds mu.
func (b *Broker) busy(held *entry) bool {
	return held.inFlight || (held.to == coreEnd && b.locked[held.key])
}

// lock takes the core end's lock on key and returns nil, or returns a
// channel that closes when the key may have become free.
func (b *Broker) lock(key string) <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.locked[key] {
		return b.wake
	}

	for _, held := range b.entries {
		if held.to == coreEnd && held.key == key && held.inFlight {
			return b.wake
		}
	}

	b.locked[key] = true

	return nil
}

// unlocker returns the function that frees key, once.
func (b *Broker) unlocker(key string) func(context.Context) error {
	var once sync.Once

	return func(context.Context) error {
		once.Do(func() { b.unlock(key) })

		return nil
	}
}

func (b *Broker) unlock(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.locked, key)
	b.signal()
}

// dropFor removes the messages waiting for node that no receiver holds.
// The caller holds mu.
func (b *Broker) dropFor(node string) {
	b.entries = slices.DeleteFunc(b.entries, func(held *entry) bool {
		return held.to == node && node != coreEnd && !held.inFlight
	})
}

// remove ends the flight of done and takes it off the broker.
func (b *Broker) remove(done *entry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.entries = slices.DeleteFunc(b.entries, func(held *entry) bool {
		return held == done
	})
	b.signal()
}

// putBack ends the flight of back and leaves it at its place, so it is
// delivered again before the later messages of its station.
func (b *Broker) putBack(back *entry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	back.inFlight = false

	b.signal()
}

// signal wakes every waiting receiver and locker. The caller holds mu.
func (b *Broker) signal() {
	close(b.wake)
	b.wake = make(chan struct{})
}

// delivery is a message in flight. It implements [queue.Delivery].
type delivery struct {
	broker  *Broker
	entry   *entry
	settled bool
	mu      sync.Mutex
}

func (d *delivery) Message() queue.Message {
	msg := d.entry.msg
	msg.Body = slices.Clone(msg.Body)

	return msg
}

func (d *delivery) Seq() int64 {
	return d.entry.seq
}

func (d *delivery) Ack(ctx context.Context) error {
	err := d.settle(ctx.Err(), d.broker.remove)
	if err != nil {
		return fmt.Errorf("memory ack: %w", err)
	}

	return nil
}

func (d *delivery) Release(context.Context) error {
	err := d.settle(nil, d.broker.putBack)
	if err != nil {
		return fmt.Errorf("memory release: %w", err)
	}

	return nil
}

// settle ends the flight once, with finish. When ended is not nil it puts
// the entry back instead, and returns ended.
func (d *delivery) settle(ended error, finish func(*entry)) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.settled {
		return queue.ErrSettled
	}

	d.settled = true

	if ended != nil {
		d.broker.putBack(d.entry)

		return ended
	}

	finish(d.entry)

	return nil
}
