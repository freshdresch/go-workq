-- On macOS, a normal sync does not reach the disk itself.
PRAGMA fullfsync=1;

CREATE TABLE IF NOT EXISTS orders(
    number TEXT PRIMARY KEY,
    customer TEXT NOT NULL,
    card TEXT NOT NULL,
    cents INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    receipt_sent INTEGER NOT NULL DEFAULT 0,
    reminded INTEGER NOT NULL DEFAULT 0
);

-- This table stands for the memory of the payment API.
CREATE TABLE IF NOT EXISTS charges(
    id INTEGER PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    order_number TEXT
);
CREATE INDEX IF NOT EXISTS charges_by_order ON charges(order_number);
