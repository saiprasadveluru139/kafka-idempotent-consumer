CREATE TABLE IF NOT EXISTS processed_events (
    consumer_id VARCHAR(255) NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consumer_id, event_id)
) ENGINE=InnoDB;
