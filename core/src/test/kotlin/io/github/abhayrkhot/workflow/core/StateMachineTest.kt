package io.github.abhayrkhot.workflow.core

import java.util.UUID
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import tools.jackson.databind.node.JsonNodeFactory

class StateMachineTest {

    private val machine = StateMachine(dispatchGraceMs = 1_000, random = { 0.999999 })
    private val input = JsonNodeFactory.instance.objectNode().put("order", 7)

    private val order = workflow("order", 1) {
        step("reserve", queue = "inventory") { compensateWith("release", retry = RetryPolicy(maxAttempts = 2)) }
        step("charge", queue = "payment") {
            retry = RetryPolicy(maxAttempts = 3, initialBackoffMs = 100)
            compensateWith("refund", retry = RetryPolicy(maxAttempts = 2))
        }
        wait("cooling-off", 5_000)
        step("ship", queue = "shipping")
    }

    private fun start() = machine.start(order, UUID.randomUUID(), input, 0).state

    private fun WorkflowState.on(event: Event, now: Long = 0): Transition? = machine.apply(order, this, event, now)

    private fun WorkflowState.result(outcome: Outcome, attempt: Int = this.attempt, value: String? = null) = Event.Result(
        ResultMessage(id, direction, step, attempt, outcome, value?.let { JsonNodeFactory.instance.stringNode(it) }, "boom".takeIf { outcome != Outcome.SUCCEEDED }),
    )

    private fun WorkflowState.succeed() = on(result(Outcome.SUCCEEDED))!!.state
    private fun WorkflowState.reject() = on(result(Outcome.REJECTED))!!

    @Test
    fun `runs steps and timers in order and collects outputs`() {
        var s = start()
        assertThat(s.phase).isEqualTo(Phase.READY)
        assertThat(s.dueAt).isEqualTo(1_000)
        s = s.on(s.result(Outcome.SUCCEEDED, value = "r-1"))!!.state
        s = s.on(s.result(Outcome.SUCCEEDED, value = "c-1"), now = 10)!!.state
        assertThat(s.step).isEqualTo(2)
        assertThat(s.phase).isEqualTo(Phase.WAITING)
        assertThat(s.dueAt).isEqualTo(5_010)
        assertThat(s.on(Event.Due, now = 5_009)).isNull()
        s = s.on(Event.Due, now = 5_010)!!.state
        s = s.succeed()
        assertThat(s.status).isEqualTo(Status.COMPLETED)
        assertThat(s.phase).isNull()
        assertThat(s.dueAt).isNull()
        assertThat(s.context.toString()).isEqualTo("""{"input":{"order":7},"reserve":"r-1","charge":"c-1"}""")
    }

    @Test
    fun `a failed attempt backs off exponentially then runs again`() {
        var s = start().succeed()
        s = s.on(s.result(Outcome.FAILED), now = 0)!!.state
        assertThat(s.phase).isEqualTo(Phase.WAITING)
        assertThat(s.dueAt).isBetween(99, 100)
        val second = s.on(Event.Due, now = 100)!!
        assertThat(second.dispatch).isTrue()
        assertThat(second.state.attempt).isEqualTo(2)
        s = second.state.on(second.state.result(Outcome.FAILED), now = 0)!!.state
        assertThat(s.dueAt).isBetween(199, 200)
    }

    @Test
    fun `a rejection is not retried and undoes the rejected step and everything before it`() {
        val t = start().succeed().reject()
        assertThat(t.deadLetter).isNull()
        assertThat(t.state.status).isEqualTo(Status.COMPENSATING)
        assertThat(t.state.step).isEqualTo(1)
        assertThat(t.state.failure).isEqualTo("boom")
        assertThat(t.state.succeed().succeed().status).isEqualTo(Status.COMPENSATED)
    }

    @Test
    fun `a step that ran out of attempts is dead-lettered and compensated`() {
        var s = start().succeed()
        repeat(2) {
            s = s.on(s.result(Outcome.FAILED))!!.state
            s = s.on(Event.Due, now = 60_000)!!.state
        }
        val t = s.on(s.result(Outcome.FAILED))!!
        assertThat(t.deadLetter).isEqualTo(DeadLetter(Direction.ACTION, 1, 3, "boom"))
        assertThat(t.state.status).isEqualTo(Status.COMPENSATING)
        assertThat(t.state.step).isEqualTo(1)
        assertThat(t.state.succeed().step).isEqualTo(0)
    }

    @Test
    fun `an attempt that never reports is timed out and retried`() {
        val s = start().copy(phase = Phase.DISPATCHED, dueAt = 300_000)
        val t = s.on(Event.Due, now = 300_000)!!
        assertThat(t.attempt!!.outcome).isEqualTo(Outcome.TIMED_OUT)
        assertThat(t.state.phase).isEqualTo(Phase.WAITING)
    }

    @Test
    fun `an unconfirmed dispatch is sent again as the same attempt`() {
        val t = start().on(Event.Due, now = 1_000)!!
        assertThat(t.dispatch).isTrue()
        assertThat(t.state.attempt).isEqualTo(1)
        assertThat(t.state.dueAt).isEqualTo(2_000)
    }

    @Test
    fun `duplicate and stale results change nothing`() {
        val first = start()
        val ok = first.result(Outcome.SUCCEEDED)
        val second = first.on(ok)!!.state
        assertThat(second.on(ok)).isNull()
        val failure = second.result(Outcome.FAILED)
        val waiting = second.on(failure)!!.state
        assertThat(waiting.on(failure)).isNull()
        val retried = waiting.on(Event.Due, now = 60_000)!!.state
        assertThat(retried.on(failure)).isNull()
        assertThat(retried.on(retried.result(Outcome.SUCCEEDED, attempt = 9))).isNull()
    }

    @Test
    fun `late success of an earlier attempt is accepted`() {
        val s = start().succeed()
        val late = s.result(Outcome.SUCCEEDED)
        val waiting = s.on(s.result(Outcome.FAILED))!!.state
        assertThat(waiting.on(late)!!.state.step).isEqualTo(2)
    }

    @Test
    fun `cancel waits for the running task and then undoes it`() {
        val s = start().succeed()
        val cancelled = s.on(Event.Cancel)!!
        assertThat(cancelled.dispatch).isFalse()
        assertThat(cancelled.state.status).isEqualTo(Status.RUNNING)
        assertThat(cancelled.state.on(Event.Cancel)).isNull()
        val t = cancelled.state.succeed()
        assertThat(t.status).isEqualTo(Status.COMPENSATING)
        assertThat(t.step).isEqualTo(1)
        val unclear = cancelled.state.on(cancelled.state.result(Outcome.FAILED))!!
        assertThat(unclear.state.step).isEqualTo(1)
        assertThat(unclear.deadLetter).isNull()
    }

    @Test
    fun `cancel during a timer undoes the finished steps at once`() {
        val s = start().succeed().succeed()
        val t = s.on(Event.Cancel)!!
        assertThat(t.dispatch).isTrue()
        assertThat(t.state.status).isEqualTo(Status.COMPENSATING)
        assertThat(t.state.step).isEqualTo(1)
    }

    @Test
    fun `a compensation that keeps failing parks the workflow until an operator retries it`() {
        var s = start().reject().state
        s = s.on(s.result(Outcome.FAILED))!!.state.on(Event.Due, now = 60_000)!!.state
        val t = s.on(s.result(Outcome.FAILED))!!
        assertThat(t.state.status).isEqualTo(Status.FAILED)
        assertThat(t.deadLetter!!.direction).isEqualTo(Direction.COMPENSATION)
        val resumed = t.state.on(Event.Retry)!!.state
        assertThat(resumed.attempt).isEqualTo(3)
        // The old failure must not use up the new budget.
        assertThat(resumed.on(t.state.copy(status = Status.COMPENSATING).result(Outcome.FAILED, attempt = 2))).isNull()
        assertThat(resumed.on(resumed.result(Outcome.FAILED))!!.state.phase).isEqualTo(Phase.WAITING)
        assertThat(resumed.succeed().status).isEqualTo(Status.COMPENSATED)
    }

    @Test
    fun `cancel with nothing done finishes immediately`() {
        val timerFirst = workflow("t", 1) { wait("w", 10); step("a", "q") }
        val s = machine.start(timerFirst, UUID.randomUUID(), input, 0).state
        assertThat(machine.apply(timerFirst, s, Event.Cancel, 0)!!.state.status).isEqualTo(Status.COMPENSATED)
    }
}
