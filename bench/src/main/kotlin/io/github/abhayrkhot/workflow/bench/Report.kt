package io.github.abhayrkhot.workflow.bench

import io.github.abhayrkhot.workflow.core.Json
import java.sql.Connection
import java.util.TreeMap

private class TaskRow(val workflow: String, val step: Int, val outcome: String, val started: Long, val finished: Long, val recorded: Long)

private fun Connection.waitUntilFinished(name: String, timeoutSeconds: Int): Long {
    val deadline = System.nanoTime() + timeoutSeconds * 1_000_000_000L
    while (true) {
        val open = prepareStatement("SELECT count(*) FROM workflows WHERE name = ? AND due_at IS NOT NULL").use { s ->
            s.setString(1, name)
            s.executeQuery().use { it.next(); it.getLong(1) }
        }
        if (open == 0L || System.nanoTime() > deadline) return open
        Thread.sleep(1_000)
    }
}

private fun Connection.tasks(name: String): List<TaskRow> = prepareStatement(
    """SELECT hex(a.workflow_id), a.step, a.outcome, coalesce(a.started_at, 0), coalesce(a.finished_at, 0), a.recorded_at
         FROM workflow_attempts a JOIN workflows w ON w.id = a.workflow_id WHERE w.name = ? ORDER BY a.workflow_id, a.step, a.attempt""",
).use { s ->
    s.setString(1, name)
    s.executeQuery().use { rs ->
        buildList { while (rs.next()) add(TaskRow(rs.getString(1), rs.getInt(2), rs.getString(3), rs.getLong(4), rs.getLong(5), rs.getLong(6))) }
    }
}

fun report(options: Options): Boolean = database("workflow").use { db ->
    val name = "bench-" + options.string("run")
    val expected = options.int("count")
    val tasksPerWorkflow = options.int("tasks", 5)
    val waitMs = options.long("wait-ms", 0)
    val open = db.waitUntilFinished(name, options.int("timeout", 300))

    val statuses = TreeMap<String, Long>()
    val changes = ArrayList<Pair<Long, Int>>() // +1 when a workflow starts, -1 when it finishes
    val created = HashMap<String, Long>()
    db.prepareStatement("SELECT hex(id), status, created_at, updated_at FROM workflows WHERE name = ?").use { s ->
        s.setString(1, name)
        s.executeQuery().use { rs ->
            while (rs.next()) {
                statuses.merge(rs.getString(2), 1, Long::plus)
                created[rs.getString(1)] = rs.getLong(3)
                changes += rs.getLong(3) to 1
                changes += rs.getLong(4) to -1
            }
        }
    }
    changes.sortWith(compareBy({ it.first }, { -it.second }))
    var now = 0
    var peak = 0
    val openPerSecond = TreeMap<Long, Int>()
    for ((time, delta) in changes) {
        now += delta
        peak = maxOf(peak, now)
        openPerSecond[time / 1_000] = now
    }

    val rows = db.tasks(name)
    val done = rows.filter { it.outcome == "SUCCEEDED" }
    val perSecond = TreeMap<Long, Int>()
    done.forEach { perSecond.merge(it.recorded / 1_000, 1, Int::plus) }
    // Best full minute (or the whole run if shorter), so ramp-up and drain do not hide or inflate the rate.
    val window = options.int("window", 60)
    val seconds = if (perSecond.isEmpty()) emptyList() else (perSecond.firstKey()..perSecond.lastKey()).map { perSecond[it] ?: 0 }
    val best = seconds.windowed(minOf(window, maxOf(1, seconds.size))).maxByOrNull { it.sum() }.orEmpty()

    // From the moment a task could start (previous step recorded, or timer due) until a worker started it.
    val pickup = ArrayList<Long>()
    val record = ArrayList<Long>()
    var previous: TaskRow? = null
    for (row in done) {
        val ready = if (previous?.workflow == row.workflow) previous!!.recorded + waitMs else created[row.workflow]!!
        pickup += maxOf(0, row.started - ready)
        record += maxOf(0, row.recorded - row.finished)
        previous = row
    }
    val steps = done.map { it.workflow to it.step }.toSet().size
    val complete = statuses["COMPLETED"] ?: 0
    println(Json.mapper.writerWithDefaultPrettyPrinter().writeValueAsString(linkedMapOf(
        "run" to name, "expectedWorkflows" to expected, "statuses" to statuses, "stillOpen" to open,
        "expectedTasks" to expected.toLong() * tasksPerWorkflow, "tasksSucceeded" to steps, "attemptsNotSucceeded" to rows.size - done.size,
        "peakOpenWorkflows" to peak, "secondsWithAtLeast100kOpen" to openPerSecond.count { it.value >= 100_000 },
        "windowSeconds" to best.size, "tasksPerSecond" to best.average().toLong(), "slowestSecondInWindow" to best.minOrNull(),
        "wholeRunTasksPerSecond" to seconds.average().toLong(),
        "taskPickupMs" to percentiles(pickup.toLongArray()), "resultToDatabaseMs" to percentiles(record.toLongArray()),
    )))
    open == 0L && complete == expected.toLong() && steps.toLong() == expected.toLong() * tasksPerWorkflow
}

/**
 * How long work stood still after a kill at --at (epoch ms). A task is affected if it was ready before the
 * workers were back; its wait is counted from the kill, or from when it became ready if that was later.
 */
fun recovery(options: Options): Boolean = database("workflow").use { db ->
    val name = "bench-" + options.string("run")
    val killedAt = options.long("at")
    val open = db.waitUntilFinished(name, options.int("timeout", 120))
    val waitMs = options.long("wait-ms", 0)
    val created = HashMap<String, Long>()
    db.prepareStatement("SELECT hex(id), created_at FROM workflows WHERE name = ?").use { s ->
        s.setString(1, name)
        s.executeQuery().use { while (it.next()) created[it.getString(1)] = it.getLong(2) }
    }
    val horizon = killedAt + options.long("horizon-ms", 15_000)
    val pickup = ArrayList<Long>()
    val record = ArrayList<Long>()
    val orphaned = ArrayList<Long>()
    var previous: TaskRow? = null
    for (row in db.tasks(name).filter { it.outcome == "SUCCEEDED" }) {
        val ready = if (previous?.workflow == row.workflow) previous!!.recorded + waitMs else created[row.workflow]!!
        if (row.started > killedAt && ready < horizon) {
            pickup += row.started - maxOf(ready, killedAt)
            if (ready < killedAt) orphaned += row.started - killedAt
        }
        if (row.recorded > killedAt && row.finished < horizon) record += row.recorded - maxOf(row.finished, killedAt)
        previous = row
    }
    println(Json.mapper.writerWithDefaultPrettyPrinter().writeValueAsString(linkedMapOf(
        "run" to name, "stillOpen" to open, "tasksWaitingAtKill" to orphaned.size,
        "waitingTasksRestartedAfterMs" to percentiles(orphaned.toLongArray()),
        "taskPickupAfterKillMs" to percentiles(pickup.toLongArray()), "resultToDatabaseAfterKillMs" to percentiles(record.toLongArray()),
    )))
    open == 0L && pickup.isNotEmpty() && maxOf(pickup.max(), record.max()) <= options.long("max-ms", 2_000)
}
