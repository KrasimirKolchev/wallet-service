CREATE TABLE `reservations` (
    `id`                  VARCHAR(36) NOT NULL PRIMARY KEY,
    `saga_id`             VARCHAR(36) NOT NULL,
    `keycloak_id`         VARCHAR(36) NOT NULL,
    `currency`            VARCHAR(10) NOT NULL,
    `quantity`            DECIMAL(38,18) NOT NULL,
    `remaining_quantity`  DECIMAL(38,18) NOT NULL,
    `status`              VARCHAR(30) NOT NULL,
    `created_at`          DATETIME(6) NOT NULL,
    `updated_at`          DATETIME(6) NOT NULL,

    CONSTRAINT `uk_reservation_saga`
        UNIQUE(`saga_id`)
);

CREATE INDEX `idx_reservation_status`
    ON `reservations`(`status`);