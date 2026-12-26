CREATE TABLE IF NOT EXISTS roze_cache_outbox (
    cache_scope VARCHAR(512) NOT NULL,
    event_id VARCHAR(36) NOT NULL,
    payload TEXT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    lease_token VARCHAR(36) NOT NULL DEFAULT '',
    available_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (cache_scope, event_id)
);
