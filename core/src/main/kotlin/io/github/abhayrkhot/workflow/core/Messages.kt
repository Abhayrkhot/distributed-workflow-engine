package io.github.abhayrkhot.workflow.core

import java.util.UUID
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.kotlinModule

enum class Direction { ACTION, COMPENSATION }

/** [REJECTED] is a definite "no" from the handler, such as insufficient funds. It is not retried. */
enum class Outcome { SUCCEEDED, FAILED, REJECTED, TIMED_OUT }

/** Engine to worker, on the topic of the task's queue, keyed by workflow id. */
data class TaskMessage(
    val workflowId: UUID,
    val workflow: String,
    val direction: Direction,
    val step: Int,
    val stepName: String,
    val task: String,
    val attempt: Int,
    val handlerTimeoutMs: Long,
    /** Epoch millis when the engine gives this attempt up. */
    val expiresAt: Long,
    /** The workflow input under `input` and the output of every completed step under its name. */
    val context: JsonNode,
) {
    /** The same for every attempt of this step, so a handler can recognise work it already did. */
    fun idempotencyKey() = "$workflowId:$stepName:$direction"
}

/** Worker to engine, keyed by workflow id. */
data class ResultMessage(
    val workflowId: UUID,
    val direction: Direction,
    val step: Int,
    val attempt: Int,
    val outcome: Outcome,
    val output: JsonNode? = null,
    val error: String? = null,
    val workerId: String? = null,
    val startedAt: Long? = null,
    val finishedAt: Long? = null,
)

object Topics {
    const val RESULTS = "workflow.results"
    const val RESULTS_DLQ = "workflow.results.dlq"
    /** Tasks that used up their attempts. */
    const val DEAD_TASKS = "workflow.dead-tasks"

    fun tasks(queue: String) = "workflow.tasks.$queue"

    /** Messages on a task topic that no worker can read. */
    fun tasksDlq(queue: String) = "workflow.tasks.$queue.dlq"
}

object Json {
    val mapper: JsonMapper = JsonMapper.builder().addModule(kotlinModule()).build()
}
