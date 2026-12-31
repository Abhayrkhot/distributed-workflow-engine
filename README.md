# Distributed Workflow Engine

A saga engine in Kotlin. You describe a workflow as a list of steps, each with a compensating action. The engine runs the steps on your services through Kafka, keeps every state change in MySQL, and undoes the finished steps when one fails for good.

It keeps working through killed workers, engines, databases and brokers. In one test Kafka lost every message and topic in the middle of a run, and all 4,000 sagas still ended with correct books.

Built with Kotlin, Spring Boot 4, MySQL 8.4, Kafka 4.2 and Kubernetes.

## Results

| | Measured |
|---|---|
| Workflows open at once | 130,996 |
| Tasks per second | 6,501 over a full minute |
| Recovery after killing a worker or an engine | 1.27 s at worst over 12 kills, with CPU to spare |
| Lost workflows or results | 0 of 234,000 workflows and 1,170,000 tasks |
| Orders with wrong books after the fault tests | 0 of 19,000 |

Four more kills on a saturated machine (95% CPU) took between 2.8 and 18.7 s. They lost nothing, but they show that fast recovery needs free CPU.

Everything ran on one shared 20-core machine with full MySQL durability (`sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`). The method, all runs and the limits are in [docs/RESULTS.md](docs/RESULTS.md), and the raw output is in [results/raw](results/raw).

## Defining a workflow

```kotlin
val order = workflow("order", 1) {
    step("reserve-stock", queue = "inventory") { compensateWith("release-stock") }
    step("charge-customer", queue = "payment") {
        retry = RetryPolicy(maxAttempts = 6, initialBackoffMs = 100, maxBackoffMs = 5_000)
        compensateWith("refund-customer")
    }
    wait("cooling-off", millis = 60_000)
    step("create-shipment", queue = "shipping") { compensateWith("cancel-shipment") }
}
```

A service handles the tasks of its queue with the `worker` library:

```kotlin
Worker(
    WorkerConfig(bootstrapServers, queue = "payment", maxConcurrentTasks = 200),
    mapOf(
        "charge-customer" to TaskHandler { task -> charge(task.operationId, task.input) },
        "refund-customer" to TaskHandler { task -> refund(task.operationId, task.input) },
    ),
    meters,
).start()
```

What a handler returns is stored in the workflow context, and later steps can read it. Throwing `TaskRejectedException` means a retry cannot help, so compensation starts right away. Any other exception is retried with exponential backoff and jitter.

## How it works

```
 client --HTTP--> engine --task--> Kafka --task--> worker (your service)
                    |  ^                              |
              MySQL <  +---------- result ---- Kafka <+
```

- **MySQL is the only source of truth.** One row holds the whole state of a workflow. Kafka only carries messages, so losing one costs time and never state.
- **One column drives all recovery.** `due_at` says when the engine must look at a workflow again. Resends, retries, timers and timeouts are all the same query, and any engine instance can pick up any workflow.
- **The state is committed before the task is sent.** If an engine dies in between, `due_at` passes and another engine sends the task again.
- **Workers commit offsets last.** A task counts as consumed only once its result is stored in Kafka, so a killed worker's tasks go to another worker.
- **Compensation includes the step that failed.** A timed-out or rejected step may still have changed something, so the engine undoes it too, then the earlier steps in reverse order.
- **Exhausted tasks become dead letters.** They are kept in MySQL and relayed to a Kafka topic. If a compensation itself runs out of attempts, the workflow becomes `FAILED` and waits for an operator to call retry.

The design and its reasons are in [docs/DESIGN.md](docs/DESIGN.md).

## What handlers must do

Tasks are delivered at least once, so handlers must be safe to repeat. `task.operationId` is the same for every attempt of a step and for its compensation. A handler needs to:

1. record the operation id in the same transaction as its change, and do nothing if it is already there
2. leave a marker when it compensates an operation it has never seen, so a late copy of the action is refused

[Participant.kt](demo/src/main/kotlin/io/github/abhayrkhot/workflow/demo/Participant.kt) is a complete example of about 50 lines.

## Running it

You need Docker. This starts MySQL, Kafka, two engines and two copies of each demo service:

```bash
docker compose --profile demo up -d --build --wait
```

Start an order and look at it:

```bash
docker compose exec engine wget -qO- --header 'Content-Type: application/json' --post-data '{"workflow":"order","businessKey":"order-1","input":{"sku":"book","quantity":1,"customer":"ada","amount":25,"destination":"london"}}' http://localhost:8080/api/v1/workflows
```

```bash
docker compose exec engine wget -qO- 'http://localhost:8080/api/v1/workflows?workflow=order&businessKey=order-1'
```

Use `"destination":"nowhere"` to see a saga that is undone.

On Kubernetes (needs `kind` and `kubectl`):

```bash
scripts/k8s-up.sh
```

This runs three Kafka brokers, MySQL, two engines and the demo services, with probes, disruption budgets and rolling updates.

## API

| Call | What it does |
|---|---|
| `POST /api/v1/definitions` | Register a workflow version. A version cannot change once registered. |
| `GET /api/v1/definitions/{name}/{version}` | Read a definition |
| `POST /api/v1/workflows` | Start a workflow. The same `businessKey` returns the existing one, so a start is safe to repeat. |
| `GET /api/v1/workflows/{id}` | State, context and every attempt |
| `GET /api/v1/workflows?workflow=&businessKey=` | Find by business key |
| `GET /api/v1/workflows?status=&before=&limit=` | List by status |
| `POST /api/v1/workflows/{id}/cancel` | Stop and undo a running workflow |
| `POST /api/v1/workflows/{id}/retry` | Resume a `FAILED` workflow |
| `GET /api/v1/dead-letters` | Tasks that ran out of attempts |

Set `WORKFLOW_API_KEY` to require an `X-Api-Key` header. Without it the engine accepts every caller and logs a warning. Health is at `/actuator/health`, metrics at `/actuator/prometheus`.

## Tests

```bash
mvn verify
```

This needs Java 21 and Docker. It runs 41 tests, including integration tests against real MySQL and Kafka, and a simulation that puts 20,000 random sagas through lost, repeated and reordered messages.

The fault tests check every order against the stock and account tables afterwards:

```bash
scripts/chaos-orders.sh
```

```bash
scripts/chaos-kafka-loss.sh
```

## Layout

| Module | Contents |
|---|---|
| `core` | Workflow definitions, messages and the state machine, with no I/O |
| `engine` | The Spring Boot service |
| `worker` | The library your services use |
| `demo` | The order saga with inventory, payment and shipping |
| `bench` | Load generator, recovery measurement and order checks |
