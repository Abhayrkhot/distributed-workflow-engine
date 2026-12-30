package io.github.abhayrkhot.workflow.demo

import io.github.abhayrkhot.workflow.worker.TaskRejectedException
import org.springframework.dao.PessimisticLockingFailureException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.transaction.support.TransactionTemplate

/**
 * How a service takes part in a saga safely. The operation is recorded in the same transaction as the change:
 *
 * - a repeated action finds its record and changes nothing
 * - a compensation without a record leaves an UNDONE marker, so a copy of the action that arrives later is refused
 */
class Participant(private val service: String, private val jdbc: JdbcTemplate, private val tx: TransactionTemplate) {

    fun apply(operationId: String, subject: String, quantity: Long, change: () -> Unit) = transaction {
        if (insert(operationId, "APPLIED", subject, quantity)) {
            change()
        } else if (lockedState(operationId) == "UNDONE") {
            throw TaskRejectedException("$operationId was already undone")
        }
    }

    fun undo(operationId: String, subject: String, quantity: Long, revert: () -> Unit) = transaction {
        if (insert(operationId, "UNDONE", subject, quantity) || lockedState(operationId) == "UNDONE") return@transaction
        revert()
        jdbc.update("UPDATE operations SET state = 'UNDONE' WHERE service = ? AND operation_id = ?", service, operationId)
    }

    private fun insert(operationId: String, state: String, subject: String, quantity: Long) = jdbc.update(
        "INSERT IGNORE INTO operations (service, operation_id, state, subject, quantity) VALUES (?, ?, ?, ?, ?)",
        service, operationId, state, subject, quantity,
    ) == 1

    private fun lockedState(operationId: String) = jdbc.queryForObject(
        "SELECT state FROM operations WHERE service = ? AND operation_id = ? FOR UPDATE", String::class.java, service, operationId,
    )

    private fun transaction(block: () -> Unit) {
        repeat(3) {
            try {
                return tx.executeWithoutResult { block() }
            } catch (_: PessimisticLockingFailureException) {
                // a deadlock victim was rolled back completely, so run it again
            }
        }
        tx.executeWithoutResult { block() }
    }
}
