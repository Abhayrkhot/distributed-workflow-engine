package io.github.abhayrkhot.workflow.core

import java.util.UUID
import tools.jackson.databind.JsonNode
import tools.jackson.databind.node.JsonNodeFactory
import tools.jackson.databind.node.ObjectNode

enum class Status(val terminal: Boolean) {
    RUNNING(false),
    COMPENSATING(false),
    COMPLETED(true),
    /** Every step that may have taken effect was undone. */
    COMPENSATED(true),
    /** A compensation used up its attempts. An operator has to fix the cause and call retry. */
    FAILED(true),
}

/** What an open workflow is waiting for. Null once it is terminal. */
enum class Phase {
    /** The task is recorded but Kafka has not confirmed it. */
    READY,
    /** The task is in Kafka or running. */
    DISPATCHED,
    /** Waiting for a timer or for the backoff before the next attempt. */
    WAITING,
}

/** The whole execution state of one workflow; one database row. */
data class WorkflowState(
    val id: UUID,
    val status: Status,
    val phase: Phase?,
    val step: Int,
    val attempt: Int,
    /** First attempt of the current retry budget. Attempt numbers never restart within a step. */
    val roundStart: Int,
    val cancelRequested: Boolean,
    /** When the engine must look at this workflow again if nothing else happens. Null once terminal. */
    val dueAt: Long?,
    val context: ObjectNode,
    val failure: String?,
) {
    val direction get() = if (status == Status.RUNNING) Direction.ACTION else Direction.COMPENSATION
}

sealed interface Event {
    data class Result(val message: ResultMessage) : Event
    /** [WorkflowState.dueAt] has passed. */
    data object Due : Event
    data object Cancel : Event
    /** Operator request to resume a [Status.FAILED] workflow with a fresh retry budget. */
    data object Retry : Event
}

data class AttemptRecord(
    val direction: Direction,
    val step: Int,
    val attempt: Int,
    val outcome: Outcome,
    val error: String?,
    val workerId: String?,
    val startedAt: Long?,
    val finishedAt: Long?,
)

data class DeadLetter(val direction: Direction, val step: Int, val attempts: Int, val error: String?)

data class Transition(
    val state: WorkflowState,
    /** Send the current task to its queue once [state] is committed. */
    val dispatch: Boolean = false,
    val attempt: AttemptRecord? = null,
    val deadLetter: DeadLetter? = null,
)

/**
 * Every rule about how a workflow moves, as a pure function of (definition, state, event, time).
 *
 * Delivery is at least once everywhere, so an event can arrive twice, late or after the workflow has moved
 * on. [apply] returns null for an event that no longer matters, which makes reprocessing safe.
 */
class StateMachine(
    /** How long a READY task may stay unconfirmed before it is sent again. */
    private val dispatchGraceMs: Long = 1_000,
    private val random: () -> Double = Math::random,
) {

    fun start(definition: WorkflowDefinition, id: UUID, input: JsonNode, now: Long): Transition {
        val context = JsonNodeFactory.instance.objectNode().set(WorkflowDefinition.INPUT, input) as ObjectNode
        val blank = WorkflowState(id, Status.RUNNING, null, 0, 1, 1, false, null, context, null)
        return enterStep(definition, blank, 0, now)
    }

    fun apply(definition: WorkflowDefinition, state: WorkflowState, event: Event, now: Long): Transition? = when (event) {
        is Event.Result -> onResult(definition, state, event.message, now)
        Event.Due -> onDue(definition, state, now)
        Event.Cancel -> onCancel(definition, state, now)
        Event.Retry -> onRetry(state, now)
    }

    fun currentTask(definition: WorkflowDefinition, state: WorkflowState): TaskSpec {
        val step = definition.steps[state.step]
        val task = if (state.direction == Direction.ACTION) step.action else step.compensation
        return checkNotNull(task) { "step ${step.name} has no ${state.direction} task" }
    }

    fun taskMessage(definition: WorkflowDefinition, state: WorkflowState, now: Long): TaskMessage {
        val task = currentTask(definition, state)
        return TaskMessage(
            state.id, definition.name, state.direction, state.step, definition.steps[state.step].name, task.task,
            state.attempt, task.handlerTimeoutMs, now + task.scheduleToCloseMs, state.context,
        )
    }

    private fun onResult(definition: WorkflowDefinition, state: WorkflowState, result: ResultMessage, now: Long): Transition? {
        if (state.status.terminal || state.step != result.step || state.direction != result.direction) return null
        if (result.attempt > state.attempt) return null
        val record = AttemptRecord(
            result.direction, result.step, result.attempt, result.outcome, result.error,
            result.workerId, result.startedAt, result.finishedAt,
        )
        if (result.outcome == Outcome.SUCCEEDED) {
            // An earlier attempt may succeed after it was given up on. The work is done, so take it.
            return onSuccess(definition, state, result.output, now).copy(attempt = record)
        }
        // A failure only counts for the attempt that is in flight.
        if (result.attempt != state.attempt || state.phase == Phase.WAITING) return null
        return failAttempt(definition, state, result.outcome, result.error, now).copy(attempt = record)
    }

    private fun onDue(definition: WorkflowDefinition, state: WorkflowState, now: Long): Transition? {
        if (state.dueAt == null || state.dueAt > now) return null
        return when (state.phase) {
            null -> null
            Phase.READY -> ready(state, state.attempt, now)
            Phase.WAITING ->
                if (isTimer(definition, state)) enterStep(definition, state, state.step + 1, now)
                else ready(state, state.attempt + 1, now)
            Phase.DISPATCHED -> {
                val error = "no result before the attempt expired"
                val record = AttemptRecord(state.direction, state.step, state.attempt, Outcome.TIMED_OUT, error, null, null, now)
                failAttempt(definition, state, Outcome.TIMED_OUT, error, now).copy(attempt = record)
            }
        }
    }

    private fun onCancel(definition: WorkflowDefinition, state: WorkflowState, now: Long): Transition? {
        if (state.status != Status.RUNNING || state.cancelRequested) return null
        val cancelled = state.copy(cancelRequested = true, failure = "cancelled")
        // While a task is out its outcome is unknown, so undoing starts when it reports or expires.
        return if (state.phase == Phase.WAITING) abandon(definition, cancelled, now) else Transition(cancelled)
    }

    private fun onRetry(state: WorkflowState, now: Long): Transition? {
        if (state.status != Status.FAILED) return null
        val attempt = state.attempt + 1
        return ready(state.copy(status = Status.COMPENSATING, roundStart = attempt), attempt, now)
    }

    private fun onSuccess(definition: WorkflowDefinition, state: WorkflowState, output: JsonNode?, now: Long): Transition {
        if (state.status == Status.COMPENSATING) return enterCompensation(definition, state, state.step - 1, now)
        val context = state.context.deepCopy()
        if (output != null) context.set(definition.steps[state.step].name, output)
        val done = state.copy(context = context)
        return if (state.cancelRequested) enterCompensation(definition, done, state.step, now)
        else enterStep(definition, done, state.step + 1, now)
    }

    private fun failAttempt(definition: WorkflowDefinition, state: WorkflowState, outcome: Outcome, error: String?, now: Long): Transition {
        val retry = currentTask(definition, state).retry
        val used = state.attempt - state.roundStart + 1
        val exhausted = used >= retry.maxAttempts
        val giveUp = outcome == Outcome.REJECTED || exhausted
        val dead = DeadLetter(state.direction, state.step, state.attempt, error)

        if (state.status == Status.COMPENSATING) {
            if (giveUp) return Transition(state.copy(status = Status.FAILED, phase = null, dueAt = null), deadLetter = dead)
        } else if (giveUp || state.cancelRequested) {
            // A rejection is an ordinary business answer. Only work that ran out of attempts is a dead letter.
            return abandon(definition, state.copy(failure = state.failure ?: error ?: "$outcome"), now)
                .copy(deadLetter = dead.takeIf { outcome != Outcome.REJECTED && exhausted })
        }
        return Transition(state.copy(phase = Phase.WAITING, dueAt = now + retry.backoffMs(used, random())))
    }

    /**
     * Starts undoing, always from the current step. Even a rejected step is included: a second delivery of the
     * same task may have been accepted, and a compensation has to cope with "nothing happened" in any case.
     */
    private fun abandon(definition: WorkflowDefinition, state: WorkflowState, now: Long): Transition =
        enterCompensation(definition, state, state.step, now)

    private fun enterStep(definition: WorkflowDefinition, state: WorkflowState, step: Int, now: Long): Transition {
        val fresh = state.copy(attempt = 1, roundStart = 1)
        if (step == definition.steps.size) {
            return Transition(fresh.copy(status = Status.COMPLETED, phase = null, step = step, dueAt = null))
        }
        val waitMs = definition.steps[step].waitMs ?: return ready(fresh.copy(step = step), 1, now)
        return Transition(fresh.copy(step = step, phase = Phase.WAITING, dueAt = now + waitMs))
    }

    private fun enterCompensation(definition: WorkflowDefinition, state: WorkflowState, from: Int, now: Long): Transition {
        val step = (from downTo 0).firstOrNull { definition.steps[it].compensation != null }
        val fresh = state.copy(attempt = 1, roundStart = 1)
        return if (step == null) Transition(fresh.copy(status = Status.COMPENSATED, phase = null, dueAt = null))
        else ready(fresh.copy(status = Status.COMPENSATING, step = step), 1, now)
    }

    private fun ready(state: WorkflowState, attempt: Int, now: Long) =
        Transition(state.copy(phase = Phase.READY, attempt = attempt, dueAt = now + dispatchGraceMs), dispatch = true)

    private fun isTimer(definition: WorkflowDefinition, state: WorkflowState) =
        state.status == Status.RUNNING && definition.steps[state.step].waitMs != null
}
