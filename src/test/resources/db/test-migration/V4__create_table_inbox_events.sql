CREATE TABLE `inbox_events` (
    `event_id`        VARCHAR(36) PRIMARY KEY UNIQUE,
    `received_at`     DATETIME(6) NOT NULL
);