CREATE SEQUENCE IF NOT EXISTS events_global_position_seq;

ALTER TABLE events
    ADD COLUMN IF NOT EXISTS global_position BIGINT
        NOT NULL DEFAULT nextval('events_global_position_seq');

CREATE INDEX IF NOT EXISTS events_global_position_idx
    ON events (global_position);
