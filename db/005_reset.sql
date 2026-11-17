TRUNCATE TABLE bids RESTART IDENTITY;

UPDATE lots
SET current_bid = 10.00,
    last_bidder_id = NULL,
    bid_count = 0,
    version = 0,
    status = 'ACTIVE',
    updated_at = TIMESTAMPTZ '2026-01-01 00:00:00+00';

VACUUM FULL lots;
ANALYZE lots;
ANALYZE bids;