-- On macOS, a normal sync does not reach the disk itself.
PRAGMA fullfsync=1;

CREATE TABLE IF NOT EXISTS orders(
    number TEXT PRIMARY KEY,
    customer TEXT NOT NULL,
    card TEXT NOT NULL,
    cents INTEGER NOT NULL,
    job TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'open'
        CHECK(status IN ('open', 'paid', 'refused', 'needs attention')),
    payment_key TEXT NOT NULL UNIQUE,
    first_charge INTEGER,
    receipt_sent INTEGER NOT NULL DEFAULT 0
);

-- The jobs that the queue does not have yet are those without settled_at. Before you delete old rows
-- or restore a backup, read "Old rows and restores" in durable/README.md.
CREATE TABLE IF NOT EXISTS outbox(
    sequence INTEGER PRIMARY KEY AUTOINCREMENT CHECK(sequence > 0),
    producer BLOB NOT NULL CHECK(length(producer) = 16),
    codec TEXT NOT NULL,
    payload BLOB NOT NULL,
    serial_key TEXT NOT NULL,
    settled_at INTEGER,
    refused TEXT CHECK(refused IS NULL OR settled_at IS NOT NULL)
) STRICT;
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;

-- This table stands for the memory of the payment API.
CREATE TABLE IF NOT EXISTS charges(
    id INTEGER PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    order_number TEXT
);
CREATE INDEX IF NOT EXISTS charges_by_order ON charges(order_number);
