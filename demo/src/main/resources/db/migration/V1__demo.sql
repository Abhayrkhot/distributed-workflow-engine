-- Each service only touches its own tables. They share a schema to keep the demo small.

CREATE TABLE operations (
    service       VARCHAR(20)  NOT NULL,
    operation_id  VARCHAR(150) NOT NULL,
    state         VARCHAR(10)  NOT NULL, -- APPLIED or UNDONE
    quantity      BIGINT       NOT NULL,
    subject       VARCHAR(100) NOT NULL,
    PRIMARY KEY (service, operation_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE stock (
    sku        VARCHAR(100) NOT NULL PRIMARY KEY,
    initial    BIGINT       NOT NULL,
    available  BIGINT       NOT NULL CHECK (available >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE accounts (
    customer  VARCHAR(100) NOT NULL PRIMARY KEY,
    initial   BIGINT       NOT NULL,
    balance   BIGINT       NOT NULL CHECK (balance >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
