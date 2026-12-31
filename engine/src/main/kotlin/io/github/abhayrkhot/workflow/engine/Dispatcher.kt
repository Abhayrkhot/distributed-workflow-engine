package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.StateMachine
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.Topics
import io.github.abhayrkhot.workflow.core.WorkflowDefinition
import io.github.abhayrkhot.workflow.core.WorkflowState
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import org.apache.kafka.common.errors.TimeoutException
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate

class Dispatch(val definition: WorkflowDefinition, val state: WorkflowState)

/**
 * Sends committed tasks to Kafka and then marks them as dispatched.
 *
 * Nothing here has to survive a crash. A task is READY in the database before it gets here, and the sweeper
 * sends every task again that stays READY for longer than the dispatch grace period.
 */
@Component
class Dispatcher(
    private val kafka: KafkaTemplate<String, ByteArray>,
    private val store: WorkflowStore,
    private val machine: StateMachine,
    private val definitions: Definitions,
    private val tx: TransactionTemplate,
    meters: MeterRegistry,
) {
    private data class Key(val id: UUID, val status: Status, val step: Int, val attempt: Int)

    private val log = LoggerFactory.getLogger(Dispatcher::class.java)
    /** Tasks handed to the producer. Keeps a Kafka outage from piling up copies of the same task. */
    private val inFlight = ConcurrentHashMap.newKeySet<Key>()
    private val stored = LinkedBlockingQueue<Confirmation>()
    private val sent = meters.counter("workflow.dispatched")
    private val failures = meters.counter("workflow.dispatch.failures")

    @Volatile private var stopping = false
    private val confirmer = thread(name = "dispatch-confirmer") { confirmLoop() }

    init {
        meters.gauge("workflow.dispatch.in.flight", inFlight) { it.size.toDouble() }
    }

    fun dispatch(dispatches: List<Dispatch>) {
        val missing = HashSet<String>()
        for (d in dispatches) {
            val key = d.state.key()
            val topic = Topics.tasks(machine.currentTask(d.definition, d.state).queue)
            // These stay READY and are sent again after the grace period.
            if (topic in missing || !inFlight.add(key)) continue
            try {
                val message = machine.taskMessage(d.definition, d.state, System.currentTimeMillis())
                kafka.send(topic, d.state.id.toString(), Json.mapper.writeValueAsBytes(message)).whenComplete { _, e ->
                    if (e == null) stored += Confirmation(d.state, message.expiresAt) else failed(key, e)
                }
            } catch (e: Exception) {
                failed(key, e)
                if (generateSequence<Throwable>(e) { it.cause }.any { it is TimeoutException }) {
                    // send() waited for a topic that does not answer. Once per batch is enough.
                    missing += topic
                    definitions.topicsMissing()
                }
            }
        }
    }

    private fun failed(key: Key, e: Throwable) {
        inFlight -= key
        failures.increment()
        log.warn("could not dispatch step {} of {}, will retry: {}", key.step, key.id, e.toString())
    }

    private fun confirmLoop() {
        val batch = ArrayList<Confirmation>()
        while (!stopping || stored.isNotEmpty()) {
            batch.clear()
            batch += stored.poll(100, TimeUnit.MILLISECONDS) ?: continue
            // A task that finishes within this pause needs no write at all, because its result says it was sent.
            if (!stopping && stored.size < CONFIRM_BATCH) Thread.sleep(CONFIRM_LINGER_MS)
            stored.drainTo(batch, CONFIRM_BATCH - 1)
            try {
                tx.executeWithoutResult { store.confirmDispatched(batch) }
                sent.increment(batch.size.toDouble())
            } catch (e: Exception) {
                log.warn("could not confirm {} dispatched tasks, they will be sent again: {}", batch.size, e.toString())
            } finally {
                batch.forEach { inFlight -= it.state.key() }
            }
        }
    }

    @PreDestroy
    fun stop() {
        stopping = true
        confirmer.join(5_000)
    }

    private fun WorkflowState.key() = Key(id, status, step, attempt)

    private companion object {
        const val CONFIRM_BATCH = 1_000
        const val CONFIRM_LINGER_MS = 100L
    }
}
