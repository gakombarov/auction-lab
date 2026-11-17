CREATE TABLE IF NOT EXISTS sellers (
    id BIGINT PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS bidders (
    id BIGINT PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    balance NUMERIC(12, 2) NOT NULL DEFAULT 100000.00,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);


CREATE TABLE IF NOT EXISTS lots (
    id BIGINT PRIMARY KEY,
    category_id INT NOT NULL DEFAULT 1,
    seller_id BIGINT NOT NULL,
    title VARCHAR(128) NOT NULL,
    initial_price NUMERIC(10, 2) NOT NULL DEFAULT 10.00,
    current_bid NUMERIC(10, 2) NOT NULL DEFAULT 10.00,
    last_bidder_id BIGINT,
    bid_count INT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    ends_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp() + interval '7 days'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
) WITH (fillfactor = 70);

CREATE TABLE IF NOT EXISTS bids (
    id BIGSERIAL PRIMARY KEY,
    lot_id BIGINT NOT NULL,
     bidder_id BIGINT NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS lot_ranges (
    worker_id INT PRIMARY KEY,
    min_lot_id BIGINT NOT NULL,
    max_lot_id BIGINT NOT NULL
);