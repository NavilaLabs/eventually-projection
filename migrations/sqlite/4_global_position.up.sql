ALTER TABLE events ADD COLUMN global_position INTEGER NOT NULL DEFAULT 0;

-- Back-fill existing rows in insertion order using rowid.
UPDATE events SET global_position = rowid;

-- Trigger: assign global_position = max(global_position) + 1 on every new row.
-- This gives a monotonically increasing sequence scoped to this table.
CREATE TRIGGER IF NOT EXISTS events_assign_global_position
AFTER INSERT ON events
FOR EACH ROW
WHEN NEW.global_position = 0
BEGIN
    UPDATE events
    SET global_position = (SELECT COALESCE(MAX(global_position), 0) + 1 FROM events WHERE global_position != 0)
    WHERE rowid = NEW.rowid;
END;

CREATE INDEX IF NOT EXISTS events_global_position_idx
    ON events (global_position);
