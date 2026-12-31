package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Event
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.RetryPolicy
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.Topics
import io.github.abhayrkhot.workflow.core.workflow
import io.github.abhayrkhot.workflow.worker.TaskHandler
import io.github.abhayrkhot.workflow.worker.TaskRejectedException
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import tools.jackson.databind.node.JsonNodeFactory

class SagaIT : IntegrationTest() {

    private val calls = ConcurrentLinkedQueue<String>()
    private fun recording(result: Any? = null) = TaskHandler { calls += it.name; result }
    private val quick = RetryPolicy(maxAttempts = 3, initialBackoffMs = 20, maxBackoffMs = 50)

    private fun saga() = workflow("$marker-saga", 1) {
        step("reserve", marker) { compensateWith("release", retry = quick) }
        step("charge", marker) { retry = quick; compensateWith("refund", retry = quick) }
        step("ship", marker) { retry = quick }
    }

    @Test
    fun `passes input and outputs along and keeps the history`() {
        val definition = workflow("$marker-ok", 1) {
            step("reserve", "$marker-a")
            wait("pause", 300)
            step("charge", "$marker-b")
        }
        worker("$marker-a", "reserve" to TaskHandler { mapOf("units" to it.input["units"].intValue()) })
        worker("$marker-b", "charge" to TaskHandler { it.outputOf("reserve")["units"].intValue() * 10 })
        val id = start(definition, input = JsonNodeFactory.instance.objectNode().put("units", 3))
        val done = awaitStatus(id, Status.COMPLETED)
        assertThat(done.state.context["charge"].intValue()).isEqualTo(30)
        assertThat(store.attempts(id).map { it.record.step to it.record.outcome })
            .containsExactly(0 to Outcome.SUCCEEDED, 2 to Outcome.SUCCEEDED)
        assertThat(done.updatedAt - done.createdAt).isGreaterThanOrEqualTo(300)
    }

    @Test
    fun `retries a flaky step and finishes`() {
        val failures = AtomicInteger(2)
        worker(marker, "reserve" to recording(), "ship" to recording(),
            "charge" to TaskHandler { if (failures.getAndDecrement() > 0) error("gateway down") else null })
        val id = start(saga())
        awaitStatus(id, Status.COMPLETED)
        assertThat(store.attempts(id).filter { it.record.step == 1 }.map { it.record.outcome })
            .containsExactly(Outcome.FAILED, Outcome.FAILED, Outcome.SUCCEEDED)
    }

    @Test
    fun `a rejection undoes the finished steps in reverse order`() {
        worker(marker, "reserve" to recording(), "charge" to recording(), "refund" to recording(), "release" to recording(),
            "ship" to TaskHandler { throw TaskRejectedException("no carrier") })
        val id = start(saga())
        assertThat(awaitStatus(id, Status.COMPENSATED).state.failure).isEqualTo("no carrier")
        assertThat(calls).containsExactly("reserve", "charge", "refund", "release")
        assertThat(store.attempts(id).filter { it.record.step == 2 }).hasSize(1)
    }

    @Test
    fun `a step that keeps failing is dead-lettered to Kafka and undone`() {
        worker(marker, "reserve" to recording(), "refund" to recording(), "release" to recording(),
            "charge" to TaskHandler { error("gateway down") })
        val id = start(saga())
        awaitStatus(id, Status.COMPENSATED)
        assertThat(calls).containsExactly("reserve", "refund", "release")
        val letter = store.deadLetters(Long.MAX_VALUE, 500).single { it.workflowId == id }
        assertThat(letter.step to letter.attempts).isEqualTo("charge" to 3)
        KafkaReader(kafka.bootstrapServers, Topics.DEAD_TASKS).use { reader ->
            reader.await { it.key() == id.toString() && String(it.value()).contains("gateway down") }
        }
    }

    @Test
    fun `a failed compensation waits for an operator and then resumes`() {
        val broken = AtomicBoolean(true)
        worker(marker, "reserve" to recording(), "refund" to recording(),
            "charge" to TaskHandler { throw TaskRejectedException("card declined") },
            "release" to TaskHandler { if (broken.get()) error("inventory down") else null })
        val id = start(saga())
        awaitStatus(id, Status.FAILED)
        broken.set(false)
        engine.apply(listOf(WorkflowEngine.Incoming(id, Event.Retry)))
        awaitStatus(id, Status.COMPENSATED)
    }

    @Test
    fun `cancel lets the running task finish and undoes it`() {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        worker(marker, "reserve" to TaskHandler { started.complete(Unit); release.await() }, "release" to recording())
        val id = start(saga())
        await().until { started.isCompleted }
        assertThat(engine.apply(listOf(WorkflowEngine.Incoming(id, Event.Cancel)))).isEqualTo(1)
        assertThat(store.find(id)!!.state.status).isEqualTo(Status.RUNNING)
        release.complete(Unit)
        awaitStatus(id, Status.COMPENSATED)
        assertThat(calls).containsExactly("release")
    }

    @Test
    fun `a handler that hangs is stopped and retried`() {
        val definition = workflow("$marker-hang", 1) {
            step("slow", marker) { retry = quick; handlerTimeoutMs = 200; scheduleToCloseMs = 5_000 }
        }
        val first = AtomicBoolean(true)
        worker(marker, "slow" to TaskHandler { if (first.getAndSet(false)) delay(60_000) })
        val id = start(definition)
        awaitStatus(id, Status.COMPLETED)
        assertThat(store.attempts(id).map { it.record.outcome }).containsExactly(Outcome.TIMED_OUT, Outcome.SUCCEEDED)
    }

    @Test
    fun `a context near the limit still completes and compensates`() {
        // MySQL returns this array with a space after every comma, which must not count.
        val input = JsonNodeFactory.instance.objectNode()
        input.putArray("n").apply { repeat(250_000) { add(1) } }
        val reject = AtomicBoolean(false)
        worker(marker, "reserve" to recording("ok"), "charge" to recording("ok"), "refund" to recording("done"), "release" to recording("done"),
            "ship" to TaskHandler { if (reject.get()) throw TaskRejectedException("no carrier") else null })
        awaitStatus(start(saga(), "$marker-1", input), Status.COMPLETED)
        reject.set(true)
        awaitStatus(start(saga(), "$marker-2", input), Status.COMPENSATED)
    }

    @Test
    fun `a handler that fails with a cancellation is retried like any other failure`() {
        val failures = AtomicInteger(1)
        worker(marker, "reserve" to recording(), "ship" to recording(),
            "charge" to TaskHandler { if (failures.getAndDecrement() > 0) throw CancellationException("downstream call was cancelled") else null })
        val id = start(saga())
        awaitStatus(id, Status.COMPLETED)
        assertThat(store.attempts(id).filter { it.record.step == 1 }.map { it.record.outcome }).containsExactly(Outcome.FAILED, Outcome.SUCCEEDED)
    }

    @Test
    fun `an output that does not fit undoes the workflow instead of blocking it`() {
        worker(marker, "reserve" to TaskHandler { "x".repeat(600_000) }, "release" to recording())
        val id = start(saga())
        assertThat(awaitStatus(id, Status.COMPENSATED).state.failure).contains("context would exceed")
    }
}
