CREATE TABLE IF NOT EXISTS events_position_seq (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY
);

ALTER TABLE events ADD COLUMN global_position BIGINT NOT NULL DEFAULT 0;

-- Back-fill existing rows: assign positions in (event_stream_id, version) order.
SET @pos := 0;
UPDATE events
SET global_position = (@pos := @pos + 1)
ORDER BY event_stream_id, `version`;

-- Trigger: insert a row into the sequence table to get the next AUTO_INCREMENT
-- value, then assign it to global_position on the new events row.
DROP TRIGGER IF EXISTS events_assign_global_position;
CREATE TRIGGER events_assign_global_position
BEFORE INSERT ON events
FOR EACH ROW
BEGIN
    INSERT INTO events_position_seq VALUES (NULL);
    SET NEW.global_position = LAST_INSERT_ID();
END;

CREATE INDEX events_global_position_idx ON events (global_position);
