-- Stage 13 review fix: fencing lease token for multi-worker webhook outbox claims.

ALTER TABLE webhook_outbox ADD COLUMN lease_token TEXT;
