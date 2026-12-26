-- Apply once to the original three-column cache outbox, before starting workers.
ALTER TABLE roze_cache_outbox ADD COLUMN attempts BIGINT NOT NULL DEFAULT 0;
ALTER TABLE roze_cache_outbox ADD COLUMN lease_token VARCHAR(36) NOT NULL DEFAULT '';
ALTER TABLE roze_cache_outbox ADD COLUMN available_at BIGINT NOT NULL DEFAULT 0;
CREATE INDEX roze_cache_due ON roze_cache_outbox(cache_scope,available_at,event_id);
