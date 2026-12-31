# Design

## State machine

`core` holds a pure function: a state and an event go in, and a new state, a task to send and an attempt record come out. It does no I/O and reads no clock, so a simulation can run it through thousands of random fault orders in seconds.

A workflow is `RUNNING`, `COMPENSATING`, `COMPLETED`, `COMPENSATED` or `FAILED`. While it is open it is also in one of three phases:

| Phase | Waiting for | When `due_at` passes |
|---|---|---|
| `READY` | Kafka to confirm the task | the task is sent again |
| `DISPATCHED` | a result | the attempt timed out: retry or compensate |
| `WAITING` | a timer or a backoff | the timer is over, or the next attempt starts |

Every task carries its step, direction and attempt number. A result that does not match the current attempt is ignored, so late and repeated messages do no harm.

## Sending a task

1. The transaction that applies a result also writes the next state as `READY`, due in one second.
2. After the commit, the task goes to Kafka.
3. Once Kafka confirms it, a background batch moves the workflow to `DISPATCHED` and sets `due_at` to the end of the attempt.

If the engine dies after step 1 or 2, the workflow is still `READY` when `due_at` passes, and another engine sends the task again. The worst case is a duplicate, which handlers must accept anyway. This does the job of an outbox table without a second row for each task.

## Timeouts

Each task has two limits. The worker stops a handler after `handlerTimeoutMs`. The engine ends an attempt after `scheduleToCloseMs`, which includes the time in the queue. A worker does not start a task that could still be running when its attempt ends. When the engine starts the next attempt, the previous one is therefore no longer running, as long as clocks agree and handlers stop when cancelled. The operation id protects the data if they do not.

## Compensation

Compensation starts with the current step, even when that step was rejected or timed out. The simulation found the reason: an earlier copy of the task may have succeeded while its result was lost. Compensating a step that never ran is safe, because the handler leaves a marker and refuses the action if it arrives later.

An action that runs out of attempts leads to compensation. A compensation that runs out of attempts leaves the workflow `FAILED`, because giving up quietly would leave the saga half undone. After the cause is fixed, retry continues at that step.

## Throughput

- Starts that arrive together share one commit. Each caller still gets an answer only after its own row is durable.
- Results are applied in batches of up to 500, with one multi-row `UPDATE`.
- The background jobs use `SKIP LOCKED`, or find rows without locks and then lock by primary key, so they do not wait for the result path.
- Transactions use `READ COMMITTED`, which avoids gap locks between neighbouring rows.

## Fault handling

| Fault | What happens |
|---|---|
| Worker dies | Kafka notices after the session timeout and gives its unfinished tasks to another worker |
| Engine dies | Another engine takes over its result partitions and all due workflows |
| MySQL is down | The API answers 503. Result processing waits and repeats the batch. |
| Kafka is down | Starts are still accepted. Tasks are sent when it returns. |
| Kafka loses its data | Topics are created again, Kafka clients are replaced, and lost tasks are resent when their attempt ends |
| A task cannot succeed | Dead letter, then compensation |
| A result cannot be read | It goes to the result dead-letter topic and the others continue |

Three problems showed up only in the fault tests:

- When a broker has forgotten a consumer group, the Kafka client reports it once and gives the consumer up for good. Spring logs the error and keeps polling, and every later poll returns nothing. The engine and the worker both react to the error with a new consumer.
- The same broker hands out producer ids from the beginning again. A producer that survived still uses its old id, so two producers can end up sharing one, and Kafka then takes new messages for repeated ones. The producer is therefore replaced together with the consumer.
- HTTP requests run on platform threads. With virtual threads on Java 21, an engine that restarted into heavy traffic had all its carrier threads pinned and hung for good.

## Settings that matter

| Setting | Value here | Why |
|---|---|---|
| Broker `group.consumer.session.timeout.ms` | 1000 | Decides how fast a dead process is noticed. Kafka's default is 45 s, and with it recovery takes that long. |
| Broker `group.consumer.heartbeat.interval.ms` | 250 | Several heartbeats per session |
| `TOPIC_PARTITIONS` | 24 | The most engines or workers that can share a queue |
| `WORKFLOW_RETENTION` | 30 days | Finished workflows are deleted after this. `FAILED` ones are kept. |
| `workflow.max-context-bytes` | 512 KB | Tasks carry the context and must fit in a Kafka message |

A one-second session timeout suits a stable network. Long garbage collection pauses or a slow network would cause extra rebalances, so raise it there and accept slower recovery.

## Limits

- There is one MySQL primary and no sharding, so it sets the throughput ceiling and its failover time adds to recovery.
- Steps run one after another. There are no parallel branches or child workflows.
- Delivery is at least once. Exactly-once effects depend on handlers following the operation id rule.
- The included Kubernetes manifests run a single MySQL pod. Use a managed or replicated MySQL in production.
