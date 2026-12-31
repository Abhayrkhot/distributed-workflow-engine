package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.AttemptRecord
import io.github.abhayrkhot.workflow.core.DeadLetter
import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.Phase
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.TaskSpec
import io.github.abhayrkhot.workflow.core.WorkflowState
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Types
import java.util.UUID
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.stereotype.Repository
import tools.jackson.databind.node.ObjectNode

class StoredWorkflow(
    val state: WorkflowState,
    val name: String,
    val version: Int,
    val businessKey: String,
    val inputHash: ByteArray,
    val contextBytes: Int,
    val createdAt: Long,
    val updatedAt: Long,
)

class Sized(val id: UUID, val contextBytes: Int)

/** A task Kafka stored, identified by the exact state that produced it. */
data class Confirmation(val state: WorkflowState, val expiresAt: Long)

data class AttemptRow(val record: AttemptRecord, val recordedAt: Long)

data class DeadLetterRow(
    val id: Long, val workflowId: UUID, val direction: Direction, val step: String, val task: String,
    val queue: String, val attempts: Int, val error: String?, val createdAt: Long,
)

@Repository
class WorkflowStore(private val jdbc: JdbcTemplate) {

    /** Inserts workflows whose business key is free and returns their ids. */
    fun insertNew(workflows: List<NewWorkflow>): Set<UUID> {
        // Not INSERT IGNORE: that would also turn invalid values into warnings.
        batch(
            """INSERT INTO workflows (id, name, version, business_key, input_hash, status, phase, step, attempt, round_start,
                                      cancel_requested, due_at, context, context_bytes, failure, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE workflows.id = workflows.id""",
            workflows,
        ) { w ->
            val s = w.state
            setBytes(1, s.id.toBytes())
            setString(2, w.name)
            setInt(3, w.version)
            setString(4, w.businessKey)
            setBytes(5, w.inputHash)
            setString(6, s.status.name)
            setString(7, s.phase?.name)
            setInt(8, s.step)
            setInt(9, s.attempt)
            setInt(10, s.roundStart)
            setBoolean(11, s.cancelRequested)
            setNullableLong(12, s.dueAt)
            val context = s.context.toString()
            setString(13, context)
            setInt(14, context.toByteArray().size)
            setString(15, s.failure)
            setLong(16, w.createdAt)
            setLong(17, w.createdAt)
        }
        return jdbc.query(
            "SELECT id FROM workflows WHERE id IN (${placeholders(workflows.size)})",
            { rs, _ -> rs.getBytes(1).toUuid() }, *workflows.map { it.state.id.toBytes() }.toTypedArray(),
        ).toSet()
    }

    fun find(id: UUID): StoredWorkflow? =
        jdbc.query("SELECT $COLUMNS FROM workflows WHERE id = ?", WORKFLOW, id.toBytes()).firstOrNull()

    fun findByBusinessKey(name: String, businessKey: String): StoredWorkflow? =
        jdbc.query("SELECT $COLUMNS FROM workflows WHERE name = ? AND business_key = ?", WORKFLOW, name, businessKey).firstOrNull()

    /** Newest first. [before] is the last id of the previous page. */
    fun list(status: Status, before: UUID?, limit: Int): List<StoredWorkflow> = jdbc.query(
        "SELECT $COLUMNS FROM workflows WHERE status = ? AND id < ? ORDER BY id DESC LIMIT ?",
        WORKFLOW, status.name, before?.toBytes() ?: ByteArray(16) { -1 }, limit,
    )

    /** Locks in id order, like every other batch, so batches wait for each other instead of deadlocking. */
    fun lock(ids: Collection<UUID>): List<StoredWorkflow> = jdbc.query(
        "SELECT $COLUMNS FROM workflows WHERE id IN (${placeholders(ids.size)}) ORDER BY id FOR UPDATE",
        WORKFLOW, *ids.map { it.toBytes() }.toTypedArray(),
    )

    fun findDue(now: Long, limit: Int): List<Sized> =
        jdbc.query("SELECT id, context_bytes FROM workflows WHERE due_at <= ? ORDER BY due_at LIMIT ?", SIZED, now, limit)

    fun sizes(ids: Collection<UUID>): List<Sized> = jdbc.query(
        "SELECT id, context_bytes FROM workflows WHERE id IN (${placeholders(ids.size)})", SIZED, *ids.map { it.toBytes() }.toTypedArray(),
    )

    /**
     * Locks those of [ids] that are still due. SKIP LOCKED lets several engines share the work.
     *
     * The search in [findDue] takes no locks on purpose. A locking scan of the due_at index would block every
     * update that moves a due time, and the more rows are overdue the worse that gets.
     */
    fun lockDue(ids: List<UUID>, now: Long): List<StoredWorkflow> = jdbc.query(
        "SELECT $COLUMNS FROM workflows FORCE INDEX (PRIMARY) WHERE id IN (${placeholders(ids.size)}) AND due_at <= ? ORDER BY id FOR UPDATE SKIP LOCKED",
        WORKFLOW, *ids.map { it.toBytes() }.toTypedArray(), now,
    )

    /** The caller holds the row locks. The context is only written where it changed, because it can be large. */
    fun update(states: List<WorkflowState>, now: Long) = bulkUpdate(
        states, STATE_COLUMNS, STATE_COLUMNS.joinToString { "w.$it = v.$it" } + ", w.updated_at = $now",
    ) { it.stateValues() }

    fun updateWithContext(states: List<WorkflowState>, now: Long) {
        val columns = STATE_COLUMNS + "context" + "context_bytes"
        bulkUpdate(states, columns, columns.joinToString { "w.$it = v.$it" } + ", w.updated_at = $now") { s ->
            val context = s.context.toString()
            s.stateValues() + context + context.toByteArray().size
        }
    }

    /**
     * Marks tasks as dispatched unless their workflow has moved on. Needs a transaction.
     *
     * Rows locked by someone else are skipped, not waited for: they are being moved on right now, usually by the
     * task's own result. Waiting here while holding hundreds of other rows would stall every result behind them.
     */
    fun confirmDispatched(confirmations: List<Confirmation>) {
        val free = jdbc.query(
            "SELECT id FROM workflows WHERE id IN (${placeholders(confirmations.size)}) AND phase = 'READY' ORDER BY id FOR UPDATE SKIP LOCKED",
            { rs, _ -> rs.getBytes(1).toUuid() }, *confirmations.map { it.state.id.toBytes() }.toTypedArray(),
        ).toSet()
        bulkUpdate(
            confirmations.filter { it.state.id in free }, listOf("status", "step", "attempt", "due_at"),
            "w.phase = 'DISPATCHED', w.due_at = v.due_at",
            " AND w.phase = 'READY' AND w.status = v.status AND w.step = v.step AND w.attempt = v.attempt",
        ) { (s, expiresAt) -> listOf(s.id.toBytes(), s.status.name, s.step, s.attempt, expiresAt) }
    }

    /** One statement for many rows. Hundreds of single UPDATEs would each be parsed and planned. */
    private fun <T> bulkUpdate(rows: List<T>, columns: List<String>, set: String, condition: String = "", values: (T) -> List<Any?>) {
        if (rows.isEmpty()) return
        val row = "ROW(${placeholders(columns.size + 1)})"
        jdbc.update(
            "UPDATE (VALUES ${List(rows.size) { row }.joinToString(",")}) AS v (id, ${columns.joinToString()}) " +
                "STRAIGHT_JOIN workflows w ON w.id = v.id$condition SET $set",
            *rows.flatMap(values).toTypedArray(),
        )
    }

    private fun WorkflowState.stateValues(): List<Any?> =
        listOf(id.toBytes(), status.name, phase?.name, step, attempt, roundStart, cancelRequested, dueAt, failure)

    /** An attempt that was timed out may still report success later; the last word wins. */
    fun insertAttempts(attempts: List<Pair<UUID, AttemptRecord>>, now: Long) = batch(
        """INSERT INTO workflow_attempts (workflow_id, direction, step, attempt, outcome, error, worker_id, started_at, finished_at, recorded_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) AS new
           ON DUPLICATE KEY UPDATE outcome = new.outcome, error = new.error, worker_id = new.worker_id,
                                   started_at = new.started_at, finished_at = new.finished_at, recorded_at = new.recorded_at""",
        attempts,
    ) { (id, a) ->
        setBytes(1, id.toBytes())
        setString(2, a.direction.name)
        setInt(3, a.step)
        setInt(4, a.attempt)
        setString(5, a.outcome.name)
        setString(6, a.error)
        setString(7, a.workerId?.take(200))
        setNullableLong(8, a.startedAt)
        setNullableLong(9, a.finishedAt)
        setLong(10, now)
    }

    fun attempts(id: UUID): List<AttemptRow> = jdbc.query(
        "SELECT * FROM workflow_attempts WHERE workflow_id = ? ORDER BY direction, IF(direction = 'ACTION', step, -step), attempt",
        { rs, _ ->
            AttemptRow(
                AttemptRecord(
                    Direction.valueOf(rs.getString("direction")), rs.getInt("step"), rs.getInt("attempt"),
                    Outcome.valueOf(rs.getString("outcome")), rs.getString("error"), rs.getString("worker_id"),
                    rs.nullableLong("started_at"), rs.nullableLong("finished_at"),
                ),
                rs.getLong("recorded_at"),
            )
        },
        id.toBytes(),
    )

    fun insertDeadLetter(id: UUID, letter: DeadLetter, stepName: String, task: TaskSpec, now: Long) {
        jdbc.update(
            """INSERT INTO dead_letters (workflow_id, direction, step, step_name, task, queue, attempts, error, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            id.toBytes(), letter.direction.name, letter.step, stepName, task.task, task.queue, letter.attempts, letter.error, now,
        )
    }

    fun deadLetters(before: Long, limit: Int): List<DeadLetterRow> =
        jdbc.query("SELECT * FROM dead_letters WHERE id < ? ORDER BY id DESC LIMIT ?", DEAD_LETTER, before, limit)

    fun lockUnpublishedDeadLetters(limit: Int): List<DeadLetterRow> = jdbc.query(
        "SELECT * FROM dead_letters WHERE published_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED", DEAD_LETTER, limit,
    )

    fun markPublished(ids: List<Long>, now: Long) {
        jdbc.update("UPDATE dead_letters SET published_at = ? WHERE id IN (${placeholders(ids.size)})", now, *ids.toTypedArray())
    }

    fun countOpen(): Long = jdbc.queryForObject("SELECT count(*) FROM workflows WHERE due_at IS NOT NULL", Long::class.java)!!

    /** Finished workflows that were created and last changed before [cutoff]. FAILED ones wait for an operator. */
    fun lockExpired(cutoff: Long, limit: Int): List<UUID> = jdbc.query(
        """SELECT id FROM workflows WHERE status IN ('COMPLETED', 'COMPENSATED') AND id < ? AND updated_at < ?
            LIMIT ? FOR UPDATE SKIP LOCKED""",
        { rs, _ -> rs.getBytes(1).toUuid() }, firstIdAt(cutoff).toBytes(), cutoff, limit,
    )

    fun delete(ids: List<UUID>) {
        val keys = ids.map { it.toBytes() }.toTypedArray()
        for ((table, column) in listOf("workflow_attempts" to "workflow_id", "dead_letters" to "workflow_id", "workflows" to "id")) {
            jdbc.update("DELETE FROM $table WHERE $column IN (${placeholders(ids.size)})", *keys)
        }
    }

    private fun <T : Any> batch(sql: String, items: List<T>, bind: PreparedStatement.(T) -> Unit) {
        if (items.isNotEmpty()) jdbc.batchUpdate(sql, items, items.size) { ps, item -> ps.bind(item) }
    }

    private fun PreparedStatement.setNullableLong(index: Int, value: Long?) =
        if (value == null) setNull(index, Types.BIGINT) else setLong(index, value)

    private companion object {
        val STATE_COLUMNS = listOf("status", "phase", "step", "attempt", "round_start", "cancel_requested", "due_at", "failure")

        const val COLUMNS = "id, name, version, business_key, input_hash, status, phase, step, attempt, round_start, " +
            "cancel_requested, due_at, context, context_bytes, failure, created_at, updated_at"

        fun placeholders(count: Int) = List(count) { "?" }.joinToString(",")

        fun ResultSet.nullableLong(column: String): Long? = getLong(column).takeUnless { wasNull() }

        val WORKFLOW = RowMapper { rs, _ ->
            StoredWorkflow(
                WorkflowState(
                    rs.getBytes("id").toUuid(), Status.valueOf(rs.getString("status")), rs.getString("phase")?.let(Phase::valueOf),
                    rs.getInt("step"), rs.getInt("attempt"), rs.getInt("round_start"), rs.getBoolean("cancel_requested"),
                    rs.nullableLong("due_at"), Json.mapper.readTree(rs.getString("context")) as ObjectNode, rs.getString("failure"),
                ),
                rs.getString("name"), rs.getInt("version"), rs.getString("business_key"), rs.getBytes("input_hash"),
                rs.getInt("context_bytes"), rs.getLong("created_at"), rs.getLong("updated_at"),
            )
        }

        val SIZED = RowMapper { rs, _ -> Sized(rs.getBytes(1).toUuid(), rs.getInt(2)) }

        val DEAD_LETTER = RowMapper { rs, _ ->
            DeadLetterRow(
                rs.getLong("id"), rs.getBytes("workflow_id").toUuid(), Direction.valueOf(rs.getString("direction")),
                rs.getString("step_name"), rs.getString("task"), rs.getString("queue"), rs.getInt("attempts"),
                rs.getString("error"), rs.getLong("created_at"),
            )
        }
    }
}
