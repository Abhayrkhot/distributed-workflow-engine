package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.WorkflowState
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import kotlin.concurrent.thread
import org.springframework.context.SmartLifecycle
import org.springframework.dao.DataAccessException
import org.springframework.dao.PessimisticLockingFailureException
import org.springframework.stereotype.Component
import org.springframework.transaction.TransactionException
import org.springframework.transaction.support.TransactionTemplate

class NewWorkflow(val state: WorkflowState, val name: String, val version: Int, val businessKey: String, val inputHash: ByteArray, val createdAt: Long)

/**
 * Puts starts that arrive together into one commit. A commit costs a disk flush, so this is what lets one
 * MySQL take thousands of starts per second. A caller is answered only after its workflow is on disk.
 */
@Component
class StartBatcher(private val store: WorkflowStore, private val tx: TransactionTemplate) : SmartLifecycle {

    private class Waiting(val workflow: NewWorkflow, val inserted: CompletableFuture<Boolean> = CompletableFuture())

    private val queue = LinkedBlockingQueue<Waiting>(MAX_WAITING)
    @Volatile private var running = false
    private var writers = emptyList<Thread>()

    /** False when the business key is already taken. */
    fun insert(workflow: NewWorkflow): Boolean {
        val waiting = Waiting(workflow)
        if (!running || !queue.offer(waiting)) throw ApiException.unavailable("too many starts are waiting")
        try {
            return waiting.inserted.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
        } catch (e: ExecutionException) {
            throw e.cause ?: e
        } catch (e: TimeoutException) {
            // It may still be stored. The client repeats the call with the same business key and finds out.
            throw ApiException.unavailable("the database is too slow")
        }
    }

    private fun writeLoop() {
        val batch = ArrayList<Waiting>()
        while (running || queue.isNotEmpty()) {
            batch.clear()
            batch += queue.poll(100, TimeUnit.MILLISECONDS) ?: continue
            queue.drainTo(batch, MAX_BATCH - 1)
            try {
                complete(batch, write(batch))
            } catch (e: Exception) {
                if (batch.size == 1 || e is TransactionException || e !is DataAccessException) batch.forEach { it.inserted.completeExceptionally(e) }
                else batch.forEach(::writeAlone) // one bad row must not fail the others
            }
        }
    }

    private fun writeAlone(waiting: Waiting) {
        try {
            complete(listOf(waiting), write(listOf(waiting)))
        } catch (e: Exception) {
            waiting.inserted.completeExceptionally(e)
        }
    }

    private fun complete(batch: List<Waiting>, inserted: Set<UUID>) = batch.forEach { it.inserted.complete(it.workflow.state.id in inserted) }

    private fun write(batch: List<Waiting>): Set<UUID> {
        // The same key twice in one batch is fine: the second row is skipped like any other duplicate.
        val rows = batch.map { it.workflow }.sortedWith(compareBy({ it.name }, { it.businessKey }))
        var attempts = 0
        while (true) {
            try {
                return tx.execute { store.insertNew(rows) }!!
            } catch (e: PessimisticLockingFailureException) {
                if (++attempts == 5) throw e
            }
        }
    }

    override fun start() {
        running = true
        writers = List(WRITERS) { thread(name = "start-writer-$it") { writeLoop() } }
    }

    /** Runs after the web server stopped taking requests, so nobody is left waiting. */
    override fun stop() {
        running = false
        writers.forEach { it.join(10_000) }
    }

    override fun isRunning() = running

    override fun getPhase() = 0

    private companion object {
        const val WRITERS = 2
        const val MAX_BATCH = 500
        const val MAX_WAITING = 10_000
        const val TIMEOUT_SECONDS = 10L
    }
}
