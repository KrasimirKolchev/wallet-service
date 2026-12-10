CREATE USER IF NOT EXISTS 'flyway_user'@'%' IDENTIFIED BY 'flywaypass';

GRANT ALL PRIVILEGES ON wallets_db.* TO 'flyway_user'@'%';

FLUSH PRIVILEGES;