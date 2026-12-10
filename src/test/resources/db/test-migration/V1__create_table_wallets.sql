CREATE TABLE `wallets` (
    `wallet_id`         VARCHAR(36) PRIMARY KEY,
    `keycloak_id`       VARCHAR(36) NOT NULL,
    `main_currency_id`  VARCHAR(10) NOT NULL,
    `created_at`        DATETIME(6) NOT NULL,
    `updated_at`        DATETIME(6) NOT NULL,
    `disabled`          BOOLEAN NOT NULL DEFAULT FALSE,

    CONSTRAINT uk_wallet_user
        UNIQUE(`keycloak_id`)
);