CREATE TABLE `wallet_dlq_events` (
    `event_id`         VARCHAR(36) NOT NULL,
    `saga_id`          VARCHAR(36),
    `event_category`   VARCHAR(20) NOT NULL DEFAULT 'TRADE_EVENT',
    `event_type`       VARCHAR(50),
    `topic`            VARCHAR(255),
    `payload`          TEXT,
    `error_message`    TEXT,
    `failed_at`        DATETIME(6),
    `reprocessed`      BOOLEAN NOT NULL DEFAULT FALSE,

    PRIMARY KEY (`event_id`)
);