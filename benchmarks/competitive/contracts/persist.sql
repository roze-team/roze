WITH received AS (
  INSERT INTO competitive_inbox(event_id,request_id,trace_id,idempotency_key,sequence,payload,received_at)
  VALUES ($1,$2,$3,$4,$5,$6,clock_timestamp())
  ON CONFLICT (event_id) DO NOTHING
  RETURNING event_id,sequence,payload
), queued AS (
  INSERT INTO competitive_outbox(event_id,topic,payload,state,created_at)
  SELECT event_id,'competitive.confirmed.v1',payload,'pending',clock_timestamp() FROM received
  RETURNING event_id
)
INSERT INTO competitive_effects(event_id,sequence,confirmed_at)
SELECT event_id,sequence,clock_timestamp() FROM received JOIN queued USING(event_id);
