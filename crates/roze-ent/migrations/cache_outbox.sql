CREATE TABLE IF NOT EXISTS roze_cache_outbox (
    cache_scope VARCHAR(512) NOT NULL,
    event_id VARCHAR(36) NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (cache_scope, event_id)
);
