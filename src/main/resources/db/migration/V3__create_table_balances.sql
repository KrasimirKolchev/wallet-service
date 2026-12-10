CREATE TABLE balances (
    `id`              BIGINT NOT NULL AUTO_INCREMENT,
    `wallet_id`       VARCHAR(36) NOT NULL,
    `currency`        VARCHAR(100) NOT NULL,
    `quantity`        DECIMAL(38,18) NOT NULL,
    `locked_qty`      DECIMAL(38,18) NOT NULL,
    `created_at`      TIMESTAMP NOT NULL,
    `updated_at`      TIMESTAMP NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT fk_balances_wallet
        FOREIGN KEY (wallet_id)
        REFERENCES wallets(wallet_id)
);