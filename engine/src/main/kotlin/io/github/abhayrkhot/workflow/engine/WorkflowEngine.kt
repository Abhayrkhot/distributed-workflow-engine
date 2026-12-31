package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.AttemptRecord
import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Event
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.Phase
import io.github.abhayrkhot.workflow.core.StateMachine
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.WorkflowState
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.slf4j.LoggerFactory
import org.springframework.dao.PessimisticLockingFailureException
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode

/**
 * Loads workflows, runs the [StateMachine] on them and stores what it decides.
 *
 * All changes of one batch commit together: new states, attempt history and dead letters. Tasks go to Kafka
 * only after the commit, so no worker ever sees a task the database does not know.
 */
@Service
class WorkflowEngine(
    private val store: WorkflowStore,
    private val definitions: Definitions,
    private val machine: StateMachine,
    private val dispatcher: Dispatcher,
    private val starts: StartBatcher,
    private val tx: TransactionTemplate,
    private val meters: MeterRegistry,
    private val properties: EngineProperties,
) {
    private val log = LoggerFactory.getLogger(WorkflowEngine::class.java)

    class Started(val workflow: StoredWorkflow, val created: Boolean)

    /** Starts a workflow once per (name, businessKey). A repeat with the same input returns the first one. */
    fun start(name: String, version: Int?, businessKey: String, input: JsonNode): Started {
        val definition = (version ?: definitions.latestVersion(name))?.let { definitions.find(name, it) }
            ?: throw ApiException.notFound("workflow definition $name${version?.let { " version $it" } ?: ""}")
        val now = System.currentTimeMillis()
        val transition = machine.start(definition, newWorkflowId(now), input, now)
        val contextBytes = transition.state.context.toString().toByteArray().size
        if (contextBytes > properties.maxContextBytes) throw ApiException.invalid("input is larger than ${properties.maxContextBytes} bytes")
        val hash = MessageDigest.getInstance("SHA-256").digest(input.toString().toByteArray())
        if (!starts.insert(NewWorkflow(transition.state, name, definition.version, businessKey, hash, now))) {
            val existing = checkNotNull(store.findByBusinessKey(name, businessKey)) { "$name '$businessKey' was deleted while it was started again" }
            if (!existing.inputHash.contentEquals(hash)) {
                throw ApiException.conflict("businessKey '$businessKey' was already used with a different input")
            }
            return Started(existing, created = false)
        }
        meters.counter("workflow.started", "workflow", name).increment()
        if (transition.dispatch) dispatcher.dispatch(listOf(Dispatch(definition, transition.state)))
        return Started(
            StoredWorkflow(transition.state, name, definition.version, businessKey, hash, contextBytes, now, now), created = true,
        )
    }

    class Incoming(val workflowId: UUID, val event: Event, val bytes: Int = 0)

    /** Applies events in order. Events for unknown workflows or that no longer matter are skipped. */
    fun apply(events: List<Incoming>): Int {
        val byWorkflow = events.groupBy { it.workflowId }
        return bySize(store.sizes(byWorkflow.keys)).sumOf { ids -> commit(byWorkflow) { store.lock(ids) } }
    }

    /** Handles workflows whose due time has passed. Returns how many were changed. */
    fun sweep(limit: Int): Int {
        val due = store.findDue(System.currentTimeMillis(), limit)
        return bySize(due).sumOf { ids -> commit(null) { store.lockDue(ids, System.currentTimeMillis()) } }
    }

    /** Splits a batch so that its contexts fit into memory together. One large workflow still goes alone. */
    private fun bySize(workflows: List<Sized>): List<List<UUID>> {
        val chunks = ArrayList<MutableList<UUID>>()
        var bytes = 0L
        for (w in workflows) {
            if (chunks.isEmpty() || bytes + w.contextBytes > MAX_BATCH_BYTES) {
                chunks += ArrayList<UUID>()
                bytes = 0
            }
            chunks.last() += w.id
            bytes += w.contextBytes
        }
        return chunks
    }

    private class Change(val workflow: StoredWorkflow, val state: WorkflowState, val dispatch: Dispatch?)

    private fun commit(events: Map<UUID, List<Incoming>>?, load: () -> List<StoredWorkflow>): Int {
        val attempts = ArrayList<Pair<UUID, AttemptRecord>>()
        val changes = retryOnDeadlock {
            attempts.clear()
            tx.execute {
                val now = System.currentTimeMillis()
                val changes = load().mapNotNull { advance(it, events?.get(it.state.id) ?: DUE, now, attempts) }
                val (withContext, rest) = changes.partition { it.state.context !== it.workflow.state.context }
                store.update(rest.map { it.state }, now)
                store.updateWithContext(withContext.map { it.state }, now)
                store.insertAttempts(attempts, now)
                changes
            }!!
        }
        dispatcher.dispatch(changes.mapNotNull { it.dispatch })
        record(changes, attempts)
        return changes.size
    }

    private fun advance(
        workflow: StoredWorkflow, events: List<Incoming>, now: Long, attempts: MutableList<Pair<UUID, AttemptRecord>>,
    ): Change? {
        val definition = definitions.get(workflow.name, workflow.version)
        var state = workflow.state
        var dispatch = false
        var changed = false
        for (incoming in events) {
            val t = machine.apply(definition, state, bounded(workflow, incoming), now) ?: continue
            t.attempt?.let { attempts += state.id to it }
            t.deadLetter?.let { store.insertDeadLetter(state.id, it, definition.steps[it.step].name, machine.currentTask(definition, state), now) }
            state = t.state
            dispatch = dispatch || t.dispatch
            changed = true
        }
        if (!changed) return null
        return Change(workflow, state, if (dispatch && state.phase == Phase.READY) Dispatch(definition, state) else null)
    }

    /** An output that no longer fits into a task message would block the workflow for good, so undo the step. */
    private fun bounded(workflow: StoredWorkflow, incoming: Incoming): Event {
        val event = incoming.event
        // Only the output of an action is stored, so nothing else can make the context grow.
        if (event !is Event.Result || event.message.direction == Direction.COMPENSATION) return event
        val output = event.message.output ?: return event
        if (workflow.contextBytes + incoming.bytes <= properties.maxContextBytes) return event
        if (workflow.contextBytes + output.toString().toByteArray().size <= properties.maxContextBytes) return event
        return Event.Result(event.message.copy(outcome = Outcome.REJECTED, output = null, error = "workflow context would exceed ${properties.maxContextBytes} bytes"))
    }

    private fun <T> retryOnDeadlock(block: () -> T): T {
        repeat(MAX_DEADLOCK_RETRIES) {
            try {
                return block()
            } catch (e: PessimisticLockingFailureException) {
                meters.counter("workflow.deadlocks").increment()
                log.debug("lock conflict, retrying", e)
            }
        }
        return block()
    }

    private fun record(changes: List<Change>, attempts: List<Pair<UUID, AttemptRecord>>) {
        for ((key, group) in attempts.groupBy { it.second.direction to it.second.outcome }) {
            meters.counter("workflow.attempts", "direction", key.first.name, "outcome", key.second.name).increment(group.size.toDouble())
        }
        val now = System.currentTimeMillis()
        for (c in changes) if (c.state.status.terminal) {
            Timer.builder("workflow.duration").tags("workflow", c.workflow.name, "status", c.state.status.name)
                .register(meters).record(now - c.workflow.createdAt, TimeUnit.MILLISECONDS)
            if (c.state.status == Status.FAILED) log.error("workflow {} needs an operator: {}", c.state.id, c.state.failure)
        }
    }

    private companion object {
        const val MAX_DEADLOCK_RETRIES = 5
        const val MAX_BATCH_BYTES = 16_000_000L
        val DUE = listOf(Incoming(UUID(0, 0), Event.Due))
    }
}
