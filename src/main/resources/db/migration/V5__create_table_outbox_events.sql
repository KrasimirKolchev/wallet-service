CREATE TABLE `outbox_events` (
    `id`                VARCHAR(36) PRIMARY KEY,
    `aggregate_id`      VARCHAR(36) NOT NULL,
    `event_type`        VARCHAR(136) NOT NULL,
    `payload`           JSON NOT NULL,
    `created_at`        DATETIME(6) NOT NULL,
    `published`         BOOLEAN NOT NULL DEFAULT FALSE,
    `published_at`      DATETIME(6),
    `processing`        BOOLEAN NOT NULL DEFAULT FALSE,
    `retry_count`       INT NOT NULL DEFAULT 0,
    `failed`            BOOLEAN NOT NULL DEFAULT FALSE,
    `failure_reason`    VARCHAR(1000)
);

CREATE INDEX `idx_outbox_unpublished`
    ON `outbox_events`(`published`, `created_at`);

CREATE INDEX idx_outbox_processing
    ON outbox_events(published, processing, created_at);