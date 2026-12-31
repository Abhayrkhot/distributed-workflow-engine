package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Event
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.Phase
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.WorkflowDefinition
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import org.slf4j.LoggerFactory
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.RecoverableDataAccessException
import org.springframework.dao.TransientDataAccessException
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Component
import org.springframework.transaction.TransactionException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.filter.OncePerRequestFilter
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler
import tools.jackson.databind.JsonNode
import tools.jackson.databind.node.JsonNodeFactory

data class StartRequest(val workflow: String, val version: Int? = null, val businessKey: String, val input: JsonNode? = null)

data class WorkflowView(
    val id: UUID, val workflow: String, val version: Int, val businessKey: String, val status: Status, val phase: Phase?,
    val currentStep: String?, val attempt: Int?, val cancelRequested: Boolean, val nextActionAt: Instant?, val failure: String?,
    val createdAt: Instant, val updatedAt: Instant,
)

data class AttemptView(
    val step: String, val direction: Direction, val attempt: Int, val outcome: Outcome, val error: String?,
    val workerId: String?, val startedAt: Instant?, val finishedAt: Instant?,
)

data class WorkflowDetail(val workflow: WorkflowView, val context: JsonNode, val attempts: List<AttemptView>)

@RestController
@RequestMapping("/api/v1")
class WorkflowController(private val engine: WorkflowEngine, private val store: WorkflowStore, private val definitions: Definitions) {

    @PostMapping("/definitions")
    fun register(@RequestBody definition: WorkflowDefinition): WorkflowDefinition = definition.also(definitions::register)

    @GetMapping("/definitions/{name}/{version}")
    fun definition(@PathVariable name: String, @PathVariable version: Int): WorkflowDefinition =
        definitions.find(name, version) ?: throw ApiException.notFound("workflow definition $name version $version")

    @PostMapping("/workflows")
    fun start(@RequestBody request: StartRequest): ResponseEntity<WorkflowView> {
        if (request.businessKey.isBlank() || request.businessKey.length > 200) throw ApiException.invalid("businessKey must have 1 to 200 characters")
        val started = engine.start(request.workflow, request.version, request.businessKey, request.input ?: JsonNodeFactory.instance.objectNode())
        return ResponseEntity.status(if (started.created) HttpStatus.CREATED else HttpStatus.OK).body(view(started.workflow))
    }

    @GetMapping("/workflows/{id}")
    fun get(@PathVariable id: UUID): WorkflowDetail {
        val workflow = load(id)
        val steps = definitions.get(workflow.name, workflow.version).steps
        val attempts = store.attempts(id).map { (a, _) ->
            AttemptView(
                steps[a.step].name, a.direction, a.attempt, a.outcome, a.error, a.workerId,
                a.startedAt?.let(Instant::ofEpochMilli), a.finishedAt?.let(Instant::ofEpochMilli),
            )
        }
        return WorkflowDetail(view(workflow), workflow.state.context, attempts)
    }

    @GetMapping("/workflows", params = ["businessKey"])
    fun byBusinessKey(@RequestParam workflow: String, @RequestParam businessKey: String): WorkflowView =
        view(store.findByBusinessKey(workflow, businessKey) ?: throw ApiException.notFound("workflow $workflow with businessKey $businessKey"))

    @GetMapping("/workflows", params = ["status"])
    fun byStatus(@RequestParam status: Status, @RequestParam(required = false) before: UUID?, @RequestParam(defaultValue = "50") limit: Int): List<WorkflowView> =
        store.list(status, before, limit.coerceIn(1, 500)).map(::view)

    /** Stops a running workflow and undoes its steps. A task that is already out is allowed to finish first. */
    @PostMapping("/workflows/{id}/cancel")
    fun cancel(@PathVariable id: UUID): WorkflowView = change(id, Event.Cancel, "only a running workflow can be cancelled once")

    /** Resumes a FAILED workflow at the compensation that ran out of attempts. */
    @PostMapping("/workflows/{id}/retry")
    fun retry(@PathVariable id: UUID): WorkflowView = change(id, Event.Retry, "only a FAILED workflow can be retried")

    @GetMapping("/dead-letters")
    fun deadLetters(@RequestParam(defaultValue = "9223372036854775807") before: Long, @RequestParam(defaultValue = "50") limit: Int): List<DeadLetterRow> =
        store.deadLetters(before, limit.coerceIn(1, 500))

    private fun change(id: UUID, event: Event, refusal: String): WorkflowView {
        load(id)
        if (engine.apply(listOf(WorkflowEngine.Incoming(id, event))) == 0) throw ApiException.conflict(refusal)
        return view(load(id))
    }

    private fun load(id: UUID) = store.find(id) ?: throw ApiException.notFound("workflow $id")

    private fun view(w: StoredWorkflow): WorkflowView {
        val s = w.state
        val open = !s.status.terminal
        val step = definitions.get(w.name, w.version).steps.getOrNull(s.step)?.name
        return WorkflowView(
            s.id, w.name, w.version, w.businessKey, s.status, s.phase, step.takeIf { open || s.status == Status.FAILED },
            s.attempt.takeIf { open }, s.cancelRequested, s.dueAt?.let(Instant::ofEpochMilli), s.failure,
            Instant.ofEpochMilli(w.createdAt), Instant.ofEpochMilli(w.updatedAt),
        )
    }
}

class ApiException private constructor(val status: HttpStatus, message: String) : RuntimeException(message) {
    companion object {
        fun invalid(message: String) = ApiException(HttpStatus.BAD_REQUEST, message)
        fun notFound(what: String) = ApiException(HttpStatus.NOT_FOUND, "$what does not exist")
        fun conflict(message: String) = ApiException(HttpStatus.CONFLICT, message)
        fun unavailable(message: String) = ApiException(HttpStatus.SERVICE_UNAVAILABLE, message)
    }
}

/** RFC 9457 problem details, for our errors and for Spring's own (bad JSON, wrong types, unknown paths). */
@RestControllerAdvice
class ApiErrors : ResponseEntityExceptionHandler() {
    @ExceptionHandler
    fun handle(e: ApiException): ProblemDetail = ProblemDetail.forStatusAndDetail(e.status, e.message!!)

    /** The database is down or overloaded. Every call is safe to repeat. */
    @ExceptionHandler(TransientDataAccessException::class, DataAccessResourceFailureException::class, RecoverableDataAccessException::class, TransactionException::class)
    fun unavailable(e: Exception): ProblemDetail {
        logger.warn("database unavailable: $e")
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "the database is unavailable, try again")
    }
}

/** Guards the API when a key is configured. Health and metrics stay open for the platform. */
@Component
class ApiKeyFilter(properties: EngineProperties) : OncePerRequestFilter() {
    private val key = properties.apiKey.toByteArray()

    init {
        if (key.isEmpty()) LoggerFactory.getLogger(ApiKeyFilter::class.java).warn("WORKFLOW_API_KEY is not set: the API accepts every caller")
    }

    // servletPath is decoded and normalised, so "/actuator/..;/api" does not get through.
    override fun shouldNotFilter(request: HttpServletRequest) = key.isEmpty() || request.servletPath.startsWith("/actuator/")

    override fun doFilterInternal(request: HttpServletRequest, response: HttpServletResponse, chain: FilterChain) {
        val given = request.getHeader("X-Api-Key")?.toByteArray()
        if (given != null && MessageDigest.isEqual(given, key)) chain.doFilter(request, response)
        else response.sendError(HttpServletResponse.SC_UNAUTHORIZED)
    }
}
