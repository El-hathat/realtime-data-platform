CREATE TABLE IF NOT EXISTS video_events (
    event_id VARCHAR(100) PRIMARY KEY,
    user_id INTEGER NOT NULL,
    video_id INTEGER NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    duration_seconds INTEGER
);

CREATE INDEX IF NOT EXISTS idx_video_user
ON video_events(user_id);

CREATE INDEX IF NOT EXISTS idx_video_event_type
ON video_events(event_type);

CREATE INDEX IF NOT EXISTS idx_video_timestamp
ON video_events(event_timestamp);