CREATE INDEX idx_outbox_events_stale_published
    ON outbox_events (claimed_at)
    WHERE status = 'PUBLISHED';
