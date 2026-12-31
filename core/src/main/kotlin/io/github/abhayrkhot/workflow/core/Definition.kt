package io.github.abhayrkhot.workflow.core

import com.fasterxml.jackson.annotation.JsonIgnore

/** Exponential backoff with jitter. The delay before retry n is in [half, full] of the capped exponential value. */
data class RetryPolicy(
    val maxAttempts: Int = 5,
    val initialBackoffMs: Long = 200,
    val multiplier: Double = 2.0,
    val maxBackoffMs: Long = 30_000,
) {
    /** [random] is in [0, 1). Jitter keeps tasks that failed together from retrying together. */
    fun backoffMs(failedAttempts: Int, random: Double): Long {
        val exponential = initialBackoffMs * Math.pow(multiplier, (failedAttempts - 1).toDouble())
        val capped = minOf(exponential, maxBackoffMs.toDouble())
        return (capped * (0.5 + 0.5 * random)).toLong()
    }
}

/**
 * One unit of work sent to a worker.
 *
 * [handlerTimeoutMs] limits one execution and is enforced by the worker. [scheduleToCloseMs] limits one
 * attempt including its time in the queue and is enforced by the engine. Workers do not start a task that
 * could outlive its attempt, so when the engine times an attempt out no handler is still running it.
 */
data class TaskSpec(
    val task: String,
    val queue: String,
    val retry: RetryPolicy = RetryPolicy(),
    val handlerTimeoutMs: Long = 10_000,
    val scheduleToCloseMs: Long = 300_000,
)

/** Either an [action] with an optional [compensation], or a durable timer of [waitMs]. */
data class StepSpec(
    val name: String,
    val action: TaskSpec? = null,
    val compensation: TaskSpec? = null,
    val waitMs: Long? = null,
)

data class WorkflowDefinition(val name: String, val version: Int, val steps: List<StepSpec>) {

    @get:JsonIgnore
    val queues: Set<String>
        get() = steps.flatMap { listOfNotNull(it.action, it.compensation) }.map { it.queue }.toSet()

    /** Throws [IllegalArgumentException] when the engine could not run this definition. */
    fun validate() {
        requireName("workflow", name, 100)
        require(version >= 1) { "version must be at least 1" }
        require(steps.isNotEmpty()) { "a workflow needs at least one step" }
        require(steps.size <= 100) { "a workflow can have at most 100 steps" }
        require(steps.map { it.name }.toSet().size == steps.size) { "step names must be unique" }
        for (step in steps) {
            requireName("step", step.name, 100)
            require(step.name != INPUT) { "'$INPUT' is reserved for the workflow input" }
            require((step.action == null) != (step.waitMs == null)) {
                "step ${step.name} must have either an action or waitMs"
            }
            require(step.waitMs == null || step.compensation == null) { "timer ${step.name} cannot have a compensation" }
            require(step.waitMs == null || step.waitMs in 0..MAX_MS) { "step ${step.name}: waitMs must be between 0 and $MAX_MS" }
            listOfNotNull(step.action, step.compensation).forEach { it.validate(step.name) }
        }
    }

    private fun TaskSpec.validate(step: String) {
        requireName("task", task, 100)
        requireName("queue", queue, 100)
        require(retry.maxAttempts >= 1) { "step $step: maxAttempts must be at least 1" }
        require(retry.initialBackoffMs >= 1 && retry.maxBackoffMs >= retry.initialBackoffMs && retry.multiplier >= 1.0) {
            "step $step: backoff must satisfy 1 <= initialBackoffMs <= maxBackoffMs and multiplier >= 1"
        }
        require(handlerTimeoutMs >= 1) { "step $step: handlerTimeoutMs must be at least 1" }
        require(retry.maxBackoffMs <= MAX_MS && scheduleToCloseMs <= MAX_MS) { "step $step: times must not exceed $MAX_MS ms" }
        require(scheduleToCloseMs > handlerTimeoutMs) { "step $step: scheduleToCloseMs must exceed handlerTimeoutMs" }
    }

    private fun requireName(what: String, value: String, max: Int) =
        require(value.length <= max && NAME.matches(value)) {
            "$what name '$value' must be 1-$max characters of letters, digits, '.', '_' or '-'"
        }

    companion object {
        const val INPUT = "input"
        /** Ten years. Far from any overflow when added to the current time. */
        const val MAX_MS = 315_360_000_000L
        private val NAME = Regex("[A-Za-z0-9][A-Za-z0-9._-]*")
    }
}

/** `workflow("order", 1) { step("reserve", queue = "inventory") { compensateWith("release") } }` */
fun workflow(name: String, version: Int, build: WorkflowBuilder.() -> Unit): WorkflowDefinition =
    WorkflowDefinition(name, version, WorkflowBuilder().apply(build).steps).also { it.validate() }

@DslMarker
annotation class WorkflowDsl

@WorkflowDsl
class WorkflowBuilder internal constructor() {
    internal val steps = mutableListOf<StepSpec>()

    fun step(name: String, queue: String, task: String = name, build: StepBuilder.() -> Unit = {}) {
        steps += StepBuilder(name, queue, task).apply(build).build()
    }

    fun wait(name: String, millis: Long) {
        steps += StepSpec(name, waitMs = millis)
    }
}

@WorkflowDsl
class StepBuilder internal constructor(private val name: String, private val queue: String, private val task: String) {
    var retry = RetryPolicy()
    var handlerTimeoutMs = 10_000L
    var scheduleToCloseMs = 300_000L
    private var compensation: TaskSpec? = null

    /** Compensations get more attempts than actions by default: giving up on one leaves the saga half undone. */
    fun compensateWith(
        task: String,
        queue: String = this.queue,
        retry: RetryPolicy = RetryPolicy(maxAttempts = 10),
        handlerTimeoutMs: Long = 10_000,
        scheduleToCloseMs: Long = 300_000,
    ) {
        compensation = TaskSpec(task, queue, retry, handlerTimeoutMs, scheduleToCloseMs)
    }

    internal fun build() =
        StepSpec(name, TaskSpec(task, queue, retry, handlerTimeoutMs, scheduleToCloseMs), compensation)
}
