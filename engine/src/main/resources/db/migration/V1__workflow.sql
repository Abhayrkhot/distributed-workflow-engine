-- Times are epoch milliseconds in UTC. Ids are UUIDv7, so new rows go to the end of the primary key.

CREATE TABLE workflow_definitions (
    name        VARCHAR(100) NOT NULL,
    version     INT          NOT NULL,
    spec        JSON         NOT NULL,
    created_at  BIGINT       NOT NULL,
    PRIMARY KEY (name, version)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

-- One row holds the whole execution state of a workflow, so every step forward is one atomic update.
CREATE TABLE workflows (
    id                BINARY(16)   NOT NULL,
    name              VARCHAR(100) NOT NULL,
    version           INT          NOT NULL,
    business_key      VARCHAR(200) NOT NULL,
    input_hash        BINARY(32)   NOT NULL,
    status            VARCHAR(16)  NOT NULL,
    phase             VARCHAR(16)  NULL,
    step              INT          NOT NULL,
    attempt           INT          NOT NULL,
    round_start       INT          NOT NULL,
    cancel_requested  BOOLEAN      NOT NULL,
    -- When the engine has to act if nothing else happens: resend, retry, fire a timer or time out.
    due_at            BIGINT       NULL,
    context           JSON         NOT NULL,
    -- UTF-8 size of the context as sent to workers. Lets batches be limited by size before loading them.
    context_bytes     INT          NOT NULL,
    failure           TEXT         NULL,
    created_at        BIGINT       NOT NULL,
    updated_at        BIGINT       NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY workflows_business_key_uq (name, business_key),
    KEY workflows_due_idx (due_at),
    KEY workflows_status_idx (status, id),
    -- An open workflow without a due time would never be looked at again.
    CONSTRAINT workflows_open_has_due CHECK (
        (status IN ('RUNNING', 'COMPENSATING') AND phase IS NOT NULL AND due_at IS NOT NULL)
        OR (status IN ('COMPLETED', 'COMPENSATED', 'FAILED') AND phase IS NULL AND due_at IS NULL))
) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

-- History: how each attempt ended.
CREATE TABLE workflow_attempts (
    workflow_id  BINARY(16)   NOT NULL,
    direction    VARCHAR(16)  NOT NULL,
    step         INT          NOT NULL,
    attempt      INT          NOT NULL,
    outcome      VARCHAR(16)  NOT NULL,
    error        TEXT         NULL,
    worker_id    VARCHAR(200) NULL,
    started_at   BIGINT       NULL,
    finished_at  BIGINT       NULL,
    recorded_at  BIGINT       NOT NULL,
    PRIMARY KEY (workflow_id, direction, step, attempt)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

-- Tasks that used up their attempts. Written with the state change, then relayed to Kafka.
CREATE TABLE dead_letters (
    id            BIGINT       NOT NULL AUTO_INCREMENT,
    workflow_id   BINARY(16)   NOT NULL,
    direction     VARCHAR(16)  NOT NULL,
    step          INT          NOT NULL,
    step_name     VARCHAR(100) NOT NULL,
    task          VARCHAR(100) NOT NULL,
    queue         VARCHAR(100) NOT NULL,
    attempts      INT          NOT NULL,
    error         TEXT         NULL,
    created_at    BIGINT       NOT NULL,
    published_at  BIGINT       NULL,
    PRIMARY KEY (id),
    KEY dead_letters_workflow_idx (workflow_id),
    KEY dead_letters_unpublished_idx (published_at, id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
