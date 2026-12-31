package io.github.abhayrkhot.workflow.bench

import io.github.abhayrkhot.workflow.core.Json
import kotlin.random.Random

private const val SKUS = 50
private const val CUSTOMERS = 1_000

/** About one order in ten cannot succeed: unknown destination, empty stock or an empty account. */
fun runOrders(options: Options): Boolean {
    database("demo").use { db ->
        db.createStatement().use { s ->
            for (i in 0 until SKUS) s.addBatch("INSERT IGNORE INTO stock VALUES ('sku-$i', ${if (i == 0) 50 else 1_000_000}, ${if (i == 0) 50 else 1_000_000})")
            for (i in 0 until CUSTOMERS) s.addBatch("INSERT IGNORE INTO accounts VALUES ('customer-$i', ${if (i < 30) 100 else 100_000_000}, ${if (i < 30) 100 else 100_000_000})")
            s.executeBatch()
        }
    }
    val run = options.string("run")
    val random = Random(run.hashCode())
    val orders = List(options.int("count")) { n ->
        mapOf(
            "workflow" to "order", "businessKey" to "$run-$n",
            "input" to mapOf(
                "sku" to "sku-${random.nextInt(SKUS)}", "quantity" to random.nextInt(1, 4), "customer" to "customer-${random.nextInt(CUSTOMERS)}",
                "amount" to random.nextInt(10, 500), "destination" to if (random.nextInt(20) == 0) "nowhere" else "city-${random.nextInt(100)}",
            ),
        )
    }
    return Engine(options.string("engine", "http://localhost:8080")).startAll(options.int("rate"), orders.size) { orders[it] }
}

/** The saga promise, checked against what the services really did: all three effects or none, each exactly once. */
fun verifyOrders(options: Options): Boolean = database("workflow").use { db ->
    val prefix = options.string("run") + "-"
    val expected = options.int("count")
    val deadline = System.nanoTime() + options.int("timeout", 180) * 1_000_000_000L
    fun number(sql: String): Long = db.createStatement().use { s -> s.executeQuery(sql).use { it.next(); it.getLong(1) } }
    while (number("SELECT count(*) FROM workflows WHERE name = 'order' AND due_at IS NOT NULL") > 0 && System.nanoTime() < deadline) Thread.sleep(500)

    val mine = "FROM workflows w WHERE w.name = 'order' AND w.business_key LIKE '$prefix%'"
    // An operation id starts with the 36 characters of its workflow id.
    fun wrong(status: String, effects: Int) = number(
        """SELECT count(*) FROM (SELECT bin_to_uuid(w.id) AS id $mine AND status = '$status') s LEFT JOIN
           (SELECT left(operation_id, 36) AS id, count(*) AS n FROM demo.operations WHERE state = 'APPLIED' GROUP BY 1) o ON o.id = s.id
           WHERE coalesce(o.n, 0) <> $effects""",
    )
    val result = linkedMapOf(
        "expected" to expected.toLong(),
        "workflows" to number("SELECT count(*) $mine"),
        "completed" to number("SELECT count(*) $mine AND status = 'COMPLETED'"),
        "compensated" to number("SELECT count(*) $mine AND status = 'COMPENSATED'"),
        "failed" to number("SELECT count(*) $mine AND status = 'FAILED'"),
        "stillOpen" to number("SELECT count(*) $mine AND due_at IS NOT NULL"),
        "attempts" to number("SELECT count(*) FROM workflow_attempts a WHERE a.workflow_id IN (SELECT w.id $mine)"),
        "attemptsNotSucceeded" to number("SELECT count(*) FROM workflow_attempts a WHERE a.outcome <> 'SUCCEEDED' AND a.workflow_id IN (SELECT w.id $mine)"),
        "completedWithMissingEffects" to wrong("COMPLETED", 3),
        "compensatedWithLeftoverEffects" to wrong("COMPENSATED", 0),
        "skusWithWrongStock" to number(
            """SELECT count(*) FROM demo.stock s WHERE s.initial - s.available <>
               (SELECT coalesce(sum(quantity), 0) FROM demo.operations o WHERE o.service = 'inventory' AND o.state = 'APPLIED' AND o.subject = s.sku)""",
        ),
        "customersWithWrongBalance" to number(
            """SELECT count(*) FROM demo.accounts a LEFT JOIN
               (SELECT subject, sum(quantity) AS total FROM demo.operations WHERE service = 'payment' AND state = 'APPLIED' GROUP BY subject) o
               ON o.subject = a.customer WHERE a.initial - a.balance <> coalesce(o.total, 0)""",
        ),
    )
    val ok = result["workflows"] == result["expected"] && listOf("failed", "stillOpen", "completedWithMissingEffects", "compensatedWithLeftoverEffects", "skusWithWrongStock", "customersWithWrongBalance").all { result[it] == 0L }
    println(Json.mapper.writerWithDefaultPrettyPrinter().writeValueAsString(result + ("ok" to ok)))
    ok
}
