-- The queue of the gateway contract (ADR 0011 and 0030 of evcorehq/ocpp).

-- queue_message holds every message that no receiver has acknowledged yet.
-- seq orders the messages; the oldest row of a station is its head.
CREATE TABLE queue_message (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- true: from a gateway node to the core. false: from the core to node.
    to_core boolean NOT NULL,
    -- The gateway node: the sender when to_core, else the receiver.
    node text NOT NULL,
    -- The station identity in lower case (ADR 0027): the order and lock key.
    station_key text NOT NULL,
    -- The station identity as the station sent it.
    station_id text NOT NULL,
    -- One encoded gateway contract message. The queue does not read it.
    body bytea NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX queue_message_to_core
    ON queue_message (station_key, seq) WHERE to_core;

CREATE INDEX queue_message_to_node
    ON queue_message (node, station_key, seq) WHERE NOT to_core;

-- queue_node holds the last heartbeat of each gateway node.
CREATE TABLE queue_node (
    node text PRIMARY KEY,
    -- The boot id the node made when it started.
    boot text NOT NULL,
    beat_at timestamptz NOT NULL
);
