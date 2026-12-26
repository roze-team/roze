CREATE TABLE IF NOT EXISTS roze_cache_outbox (
    cache_scope VARCHAR(512) CHARACTER SET ascii NOT NULL,
    event_id VARCHAR(36) CHARACTER SET ascii NOT NULL,
    payload LONGTEXT NOT NULL,
    PRIMARY KEY (cache_scope, event_id)
) ENGINE=InnoDB;
