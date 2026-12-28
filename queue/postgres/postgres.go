// Package postgres is the PostgreSQL backend of the queue port, the default
// queue of the engine (ADR 0011, 0018 and 0030 of github.com/evcorehq/ocpp).
//
// It keeps the rules of package queue with two tables of the shared data
// model (ADR 0027): queue_message and queue_node. The migrations that create
// them are [Migrations]. The core runs them on start with golang-migrate
// (ADR 0031 of evcorehq/ocpp); any tool that reads files named
// NNNN_name.up.sql can run them too.
//
// # Getting started
//
// Run the files of [Migrations] on the database first. Then each program opens
// its own end, and uses it through the interfaces of package queue:
//
//	database, err := sql.Open("pgx", os.Getenv("OCPP_DATABASE_URL"))
//	// ...
//	core := postgres.NewCore(database) // in the core
//
//	gateway, err := postgres.NewGateway(database, "gateway-a") // in a gateway
//
// The example of package queue shows a message in each direction. It uses the
// in-memory backend, and works the same with this one.
//
// # How it keeps the rules
//
//   - Order. Every message gets the next value of an identity column, its
//     sequence number. Publish holds a transaction advisory lock on the
//     station while it inserts, so the numbers of one station grow in the
//     order its messages become visible. The head of a station is its
//     oldest row.
//   - One consumer per station. Receive takes a transaction advisory lock on
//     the station key, reads the head row and keeps the transaction open
//     until the receiver acknowledges or releases. LockStation takes the
//     same lock. A receiver that dies loses its connection, PostgreSQL ends
//     its transaction and frees the lock, and the next receiver gets the
//     same row again.
//   - At least once. Ack deletes the row and commits. Release rolls back.
//
// The lock key of a station is hashtext of its key: 32 bits. Two stations
// can share a lock. That only serializes them, the same as one station; it
// breaks no rule. So a station that waits while another one is in flight
// is not a fault.
//
// Each Delivery and each LockStation holds one connection of the pool and
// one open transaction until it ends. Size the pool for the receivers and
// the Command API calls that run at once. A Delivery stays open while the
// core works on its message, the Decider wait included, and an open
// transaction keeps vacuum from removing dead queue_message rows. That is
// the cost ADR 0030 section 7 accepts for a lock that dies with its
// consumer; the Decider deadline (ADR 0017) bounds it.
//
// # Polling
//
// Receive polls every 100 milliseconds while nothing waits for its end. It
// does not use LISTEN and NOTIFY: a listening connection needs the driver's
// own API outside database/sql, and a lost notification would still need a
// poll as a safety net. The OCPP timeouts are tens of seconds, so 100
// milliseconds of delay is small, and an idle poll is one index scan.
// LISTEN and NOTIFY can come later as a wake-up hint without changing the
// port.
//
// The package uses database/sql only. The caller opens the database with
// the pgx driver (ADR 0020).
package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sync"
	"time"

	"github.com/evcorehq/ocpp-gateway/queue"
)

// MigrationName identifies the queue's migrations: the core keeps their
// version in the table migration_queue.
const MigrationName = "queue"

// pollInterval is how long Receive and LockStation wait before they look
// again.
const pollInterval = 100 * time.Millisecond

// candidates is how many waiting stations Receive reads in one page.
const candidates = 32

// firstPage is the offset of the first page of waiting stations.
const firstPage = 0

// The class ids of the two-key advisory locks, one per kind of lock, so
// that the keys of the core end, of the gateway end and of Publish never
// meet. Each is ASCII text read as a 32-bit integer.
const (
	// coreClass ("qcor") locks a station at the core end.
	coreClass int32 = 0x71636f72
	// nodeClass ("qnod") locks a station at a gateway end.
	nodeClass int32 = 0x716e6f64
	// publishClass ("qpub") orders the publishers of a station.
	publishClass int32 = 0x71707562
)

// coreEnd is the node name of the core end.
const coreEnd = ""

// microsecond converts the durations that PostgreSQL returns.
const microsecond = int64(time.Microsecond)

// noSeq is the sequence number of a delivery before its row is read.
const noSeq = 0

// Error texts that several returns share.
const (
	waitingFailed = "waiting stations: %w"
	nodesFailed   = "postgres nodes: %w"
	ackFailed     = "postgres ack: %w"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations returns the migration files that create the queue's tables,
// one file per migration at the root.
func Migrations() fs.FS {
	sub, err := fs.Sub(migrations, "migrations")
	if err != nil {
		// fs.Sub fails only on an invalid path, and "migrations" is valid.
		return migrations
	}

	return sub
}

// end is what both ends share: Publish and Receive.
type end struct {
	db *sql.DB
	// node is coreEnd at the core end, else the gateway node id.
	node string
}

// Core is the core end of the queue. It implements [queue.Core].
type Core struct {
	end
}

// Gateway is the end of one gateway node. It implements [queue.Gateway].
type Gateway struct {
	end
}

// NewCore opens the core end on db.
func NewCore(db *sql.DB) *Core {
	return &Core{end: end{db: db, node: coreEnd}}
}

// NewGateway opens the end of the gateway node named node on db. An empty
// node gives an error that wraps [queue.ErrInvalidNode].
func NewGateway(db *sql.DB, node string) (*Gateway, error) {
	if node == coreEnd {
		return nil, fmt.Errorf("postgres: %w", queue.ErrInvalidNode)
	}

	return &Gateway{end: end{db: db, node: node}}, nil
}

// Publish puts msg on the queue for the other end. See [queue.Queue].
func (e *end) Publish(ctx context.Context, msg queue.Message) error {
	msg, err := queue.Check(msg, e.node)
	if err != nil {
		return fmt.Errorf("postgres publish: %w", err)
	}

	toCore := e.node != coreEnd
	key := queue.StationKey(msg.StationID)
	lockKey := key

	if !toCore {
		lockKey = msg.Node + "\x1f" + key
	}

	err = e.inTx(ctx, func(txn *sql.Tx) error {
		_, err := txn.ExecContext(ctx,
			`SELECT pg_advisory_xact_lock($1, hashtext($2))`,
			publishClass, lockKey,
		)
		if err != nil {
			return fmt.Errorf("lock: %w", err)
		}

		_, err = txn.ExecContext(ctx,
			`INSERT INTO queue_message
				(to_core, node, station_key, station_id, body)
			VALUES ($1, $2, $3, $4, $5)`,
			toCore, msg.Node, key, msg.StationID, nonNil(msg.Body),
		)
		if err != nil {
			return fmt.Errorf("insert: %w", err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("postgres publish: %w", err)
	}

	return nil
}

// Receive waits for the next message for this end. See [queue.Queue].
//
//nolint:ireturn // The port hands out a queue.Delivery.
func (e *end) Receive(ctx context.Context) (queue.Delivery, error) {
	for {
		found, err := e.take(ctx)
		if err != nil {
			return nil, fmt.Errorf("postgres receive: %w", err)
		}

		if found != nil {
			return found, nil
		}

		err = wait(ctx)
		if err != nil {
			return nil, fmt.Errorf("postgres receive: %w", err)
		}
	}
}

// take tries the stations that have a message for this end, oldest first,
// and returns the head of the first one it can lock, or nil. It pages past
// stations that other receivers hold, so a station never waits behind more
// than candidates stations in flight.
func (e *end) take(ctx context.Context) (*delivery, error) {
	offset := firstPage

	for {
		keys, err := e.waiting(ctx, offset)
		if err != nil {
			return nil, err
		}

		// A short page is the last one: nil, nil means nothing is free.
		found, err := e.takeFirst(ctx, keys)
		if err != nil || found != nil || len(keys) < candidates {
			return found, err
		}

		offset += candidates
	}
}

// takeFirst returns the head of the first station in keys it can lock, or
// nil.
func (e *end) takeFirst(ctx context.Context, keys []string) (*delivery, error) {
	for _, key := range keys {
		found, err := e.takeHead(ctx, key)
		if err != nil || found != nil {
			return found, err
		}
	}

	return nil, nil //nolint:nilnil // Every station is held.
}

// waiting returns one page of the keys of the stations with a message for
// this end, the station with the oldest message first.
func (e *end) waiting(ctx context.Context, offset int) ([]string, error) {
	query := `SELECT station_key FROM queue_message WHERE to_core
		GROUP BY station_key ORDER BY min(seq) LIMIT $1 OFFSET $2`
	args := []any{candidates, offset}

	if e.node != coreEnd {
		query = `SELECT station_key FROM queue_message
			WHERE NOT to_core AND node = $3
			GROUP BY station_key ORDER BY min(seq) LIMIT $1 OFFSET $2`

		args = append(args, e.node)
	}

	rows, err := e.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf(waitingFailed, err)
	}

	defer func() { _ = rows.Close() }()

	keys := []string{}

	for rows.Next() {
		var key string

		err = rows.Scan(&key)
		if err != nil {
			return nil, fmt.Errorf(waitingFailed, err)
		}

		keys = append(keys, key)
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf(waitingFailed, err)
	}

	return keys, nil
}

// takeHead locks the station key at this end and returns its head message,
// in flight in an open transaction. It returns nil when another receiver
// holds the station or the station has no message left.
func (e *end) takeHead(ctx context.Context, key string) (*delivery, error) {
	// The transaction outlives ctx: it lasts until Ack or Release.
	txn, err := e.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}

	found, err := e.head(ctx, txn, key)
	if err != nil || found == nil {
		_ = txn.Rollback()

		return nil, err
	}

	return found, nil
}

// head takes the lock and reads the head row inside txn.
func (e *end) head(
	ctx context.Context,
	txn *sql.Tx,
	key string,
) (*delivery, error) {
	class, lockKey := coreClass, key
	query := `SELECT seq, station_id, node, body FROM queue_message
		WHERE to_core AND station_key = $1 ORDER BY seq LIMIT 1`
	args := []any{key}

	if e.node != coreEnd {
		class, lockKey = nodeClass, e.node+"\x1f"+key
		query = `SELECT seq, station_id, node, body FROM queue_message
			WHERE NOT to_core AND node = $2 AND station_key = $1
			ORDER BY seq LIMIT 1`

		args = append(args, e.node)
	}

	var locked bool

	err := txn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_xact_lock($1, hashtext($2))`,
		class, lockKey,
	).Scan(&locked)
	if err != nil {
		return nil, fmt.Errorf("lock station: %w", err)
	}

	if !locked {
		return nil, nil //nolint:nilnil // Another receiver holds it.
	}

	found := &delivery{
		txn: txn,
		seq: noSeq,
		msg: queue.Message{StationID: "", Node: "", Body: nil},
		mu:  sync.Mutex{},
	}

	err = txn.QueryRowContext(ctx, query, args...).Scan(
		&found.seq, &found.msg.StationID, &found.msg.Node, &found.msg.Body,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil //nolint:nilnil // Taken while we looked.
	}

	if err != nil {
		return nil, fmt.Errorf("read head: %w", err)
	}

	return found, nil
}

// LockStation holds the station at the core end. See [queue.Core].
func (c *Core) LockStation(
	ctx context.Context,
	stationID string,
) (func(context.Context) error, error) {
	key := queue.StationKey(stationID)

	for {
		unlock, err := tryLock(ctx, c.db, key)
		if !errors.Is(err, errLockHeld) {
			return unlock, err
		}

		err = wait(ctx)
		if err != nil {
			return nil, fmt.Errorf("postgres lock station: %w", err)
		}
	}
}

// errLockHeld reports that another holder has the station's lock.
var errLockHeld = errors.New("station lock held")

// tryLock takes the core end's lock on key in a new transaction and
// returns the function that commits it, or errLockHeld.
func tryLock(
	ctx context.Context,
	db *sql.DB,
	key string,
) (func(context.Context) error, error) {
	// The transaction outlives ctx: it lasts until unlock.
	txn, err := db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, fmt.Errorf("postgres lock station: begin: %w", err)
	}

	var locked bool

	err = txn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_xact_lock($1, hashtext($2))`,
		coreClass, key,
	).Scan(&locked)
	if err != nil {
		_ = txn.Rollback()

		return nil, fmt.Errorf("postgres lock station: %w", err)
	}

	if !locked {
		_ = txn.Rollback()

		return nil, errLockHeld
	}

	return committer(txn), nil
}

// committer returns the function that commits txn, once.
func committer(txn *sql.Tx) func(context.Context) error {
	var once sync.Once

	return func(context.Context) error {
		err := sql.ErrTxDone

		once.Do(func() { err = txn.Commit() })

		if err != nil {
			return fmt.Errorf("postgres unlock station: %w", err)
		}

		return nil
	}
}

// Nodes returns every gateway node that has beaten. See [queue.Core].
func (c *Core) Nodes(ctx context.Context) ([]queue.Node, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT node, boot,
			(extract(epoch FROM now() - beat_at) * 1000000)::bigint
		FROM queue_node`,
	)
	if err != nil {
		return nil, fmt.Errorf(nodesFailed, err)
	}

	defer func() { _ = rows.Close() }()

	nodes := []queue.Node{}

	for rows.Next() {
		var (
			node   queue.Node
			micros int64
		)

		err = rows.Scan(&node.ID, &node.Boot, &micros)
		if err != nil {
			return nil, fmt.Errorf(nodesFailed, err)
		}

		node.Age = time.Duration(micros * microsecond)
		nodes = append(nodes, node)
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf(nodesFailed, err)
	}

	return nodes, nil
}

// Forget removes node and every message still waiting for it. See
// [queue.Core].
func (c *Core) Forget(ctx context.Context, node string) error {
	err := c.inTx(ctx, func(txn *sql.Tx) error {
		_, err := txn.ExecContext(ctx,
			`DELETE FROM queue_node WHERE node = $1`, node,
		)
		if err != nil {
			return fmt.Errorf("delete node: %w", err)
		}

		return dropFor(ctx, txn, node)
	})
	if err != nil {
		return fmt.Errorf("postgres forget: %w", err)
	}

	return nil
}

// Beat records that the node is alive. See [queue.Gateway].
func (g *Gateway) Beat(ctx context.Context, boot string) error {
	if boot == "" {
		return fmt.Errorf(
			"postgres beat: %w: empty boot id",
			queue.ErrInvalidNode,
		)
	}

	err := g.inTx(ctx, func(txn *sql.Tx) error {
		return g.writeBeat(ctx, txn, boot)
	})
	if err != nil {
		return fmt.Errorf("postgres beat: %w", err)
	}

	return nil
}

// Backlog reports what the station has waiting for the core. See
// [queue.Gateway].
func (g *Gateway) Backlog(
	ctx context.Context,
	stationID string,
) (queue.Backlog, error) {
	var (
		backlog queue.Backlog
		micros  int64
	)

	err := g.db.QueryRowContext(ctx,
		`SELECT count(*), coalesce(sum(octet_length(body)), 0),
			coalesce((extract(epoch FROM now() - min(published_at))
				* 1000000)::bigint, 0)
		FROM queue_message
		WHERE to_core AND node = $1 AND station_key = $2`,
		g.node, queue.StationKey(stationID),
	).Scan(&backlog.Messages, &backlog.Bytes, &micros)
	if err != nil {
		return queue.Backlog{}, fmt.Errorf("postgres backlog: %w", err)
	}

	backlog.Oldest = time.Duration(micros * microsecond)

	return backlog, nil
}

// writeBeat drops the messages of an earlier boot and writes the beat.
func (g *Gateway) writeBeat(
	ctx context.Context,
	txn *sql.Tx,
	boot string,
) error {
	var last string

	err := txn.QueryRowContext(ctx,
		`SELECT boot FROM queue_node WHERE node = $1 FOR UPDATE`,
		g.node,
	).Scan(&last)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read node: %w", err)
	}

	if last != boot {
		err = dropFor(ctx, txn, g.node)
		if err != nil {
			return err
		}
	}

	_, err = txn.ExecContext(ctx,
		`INSERT INTO queue_node (node, boot, beat_at)
		VALUES ($1, $2, now())
		ON CONFLICT (node)
		DO UPDATE SET boot = excluded.boot, beat_at = excluded.beat_at`,
		g.node, boot,
	)
	if err != nil {
		return fmt.Errorf("write node: %w", err)
	}

	return nil
}

// inTx runs work in a transaction and commits it.
func (e *end) inTx(ctx context.Context, work func(*sql.Tx) error) error {
	txn, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}

	err = work(txn)
	if err != nil {
		_ = txn.Rollback()

		return err
	}

	err = txn.Commit()
	if err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	return nil
}

// dropFor deletes the messages waiting for node.
func dropFor(ctx context.Context, txn *sql.Tx, node string) error {
	_, err := txn.ExecContext(ctx,
		`DELETE FROM queue_message WHERE NOT to_core AND node = $1`, node,
	)
	if err != nil {
		return fmt.Errorf("drop messages of node: %w", err)
	}

	return nil
}

// wait sleeps for one poll interval, or until ctx ends.
func wait(ctx context.Context) error {
	timer := time.NewTimer(pollInterval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return fmt.Errorf("wait: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}

// nonNil returns body, or an empty slice for nil: the column is NOT NULL.
func nonNil(body []byte) []byte {
	if body == nil {
		return []byte{}
	}

	return body
}

// delivery is a message in flight, held by an open transaction that holds
// the station's lock. It implements [queue.Delivery].
type delivery struct {
	txn *sql.Tx
	msg queue.Message
	seq int64
	mu  sync.Mutex
}

func (d *delivery) Message() queue.Message {
	msg := d.msg
	msg.Body = append([]byte(nil), d.msg.Body...)

	return msg
}

func (d *delivery) Seq() int64 {
	return d.seq
}

// Ack deletes the row and commits. On any failure the transaction rolls
// back and the message stays.
func (d *delivery) Ack(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.txn == nil {
		return fmt.Errorf(ackFailed, queue.ErrSettled)
	}

	txn := d.txn
	d.txn = nil

	_, err := txn.ExecContext(ctx,
		`DELETE FROM queue_message WHERE seq = $1`, d.seq,
	)
	if err != nil {
		_ = txn.Rollback()

		return fmt.Errorf(ackFailed, err)
	}

	err = txn.Commit()
	if err != nil {
		return fmt.Errorf(ackFailed, err)
	}

	return nil
}

// Release rolls back, which frees the station for the next receiver.
func (d *delivery) Release(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.txn == nil {
		return fmt.Errorf("postgres release: %w", queue.ErrSettled)
	}

	txn := d.txn
	d.txn = nil

	err := txn.Rollback()
	if err != nil && !errors.Is(err, sql.ErrTxDone) {
		return fmt.Errorf("postgres release: %w", err)
	}

	return nil
}
