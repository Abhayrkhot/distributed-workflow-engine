package io.github.abhayrkhot.workflow.core

import java.util.PriorityQueue
import java.util.UUID
import kotlin.random.Random
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import tools.jackson.databind.node.JsonNodeFactory

/**
 * Runs random sagas over a network that loses, duplicates, delays and reorders messages, with handlers that
 * fail before or after taking effect. Participants follow the documented contract: idempotent, and a
 * compensation blocks a later copy of its action. Every run must end with the effects its status promises.
 */
class StateMachineSimulationTest {

    @Test
    fun `every saga ends completely done or completely undone`() {
        val seen = mutableMapOf<Status, Int>()
        for (seed in 1..20_000) {
            val status = Simulation(seed).run()
            seen.merge(status, 1, Int::plus)
        }
        assertThat(seen.keys).containsExactlyInAnyOrder(Status.COMPLETED, Status.COMPENSATED)
        assertThat(seen.values).allMatch { it > 1_000 }
    }

    private class Simulation(private val seed: Int) {
        val random = Random(seed)
        val machine = StateMachine(dispatchGraceMs = 1_000, random = random::nextDouble)
        val definition = randomDefinition()
        val network = PriorityQueue<Pair<Long, Any>>(compareBy { it.first })
        val applied = linkedSetOf<Int>()
        val undone = mutableSetOf<Int>()
        val undoOrder = mutableListOf<Int>()
        var now = 0L
        var state = accept(machine.start(definition, UUID(0, seed.toLong()), JsonNodeFactory.instance.objectNode(), 0))

        fun run(): Status {
            val cancelAt = if (random.nextInt(5) == 0) random.nextLong(20_000) else Long.MAX_VALUE
            var steps = 0
            while (true) {
                check(++steps < 100_000) { "seed $seed does not terminate: $state" }
                if (state.status == Status.FAILED) state = accept(machine.apply(definition, state, Event.Retry, now)!!)
                val message = network.peek()
                val due = state.dueAt
                if (message == null && due == null) break
                if (due == null || (message != null && message.first <= due)) {
                    network.poll()
                    now = maxOf(now, message!!.first)
                    when (val m = message.second) {
                        is TaskMessage -> work(m)
                        is ResultMessage -> feed(Event.Result(m))
                    }
                } else {
                    now = maxOf(now, due)
                    feed(Event.Due)
                }
                if (now >= cancelAt) feed(Event.Cancel)
            }
            verify()
            return state.status
        }

        fun feed(event: Event) {
            machine.apply(definition, state, event, now)?.let { state = accept(it) }
        }

        fun accept(t: Transition): WorkflowState {
            assertThat(t.state.dueAt == null).isEqualTo(t.state.status.terminal)
            assertThat(t.state.phase == null).isEqualTo(t.state.status.terminal)
            var next = t.state
            if (t.dispatch) {
                val message = machine.taskMessage(definition, next, now)
                if (random.nextInt(10) != 0) {
                    // Confirmed by Kafka, though it may still be lost afterwards.
                    if (random.nextInt(10) != 0) next = next.copy(phase = Phase.DISPATCHED, dueAt = message.expiresAt)
                    if (random.nextInt(20) != 0) send(message)
                }
            }
            return next
        }

        fun send(message: Any) {
            repeat(if (random.nextInt(8) == 0) 2 else 1) { network += (now + random.nextLong(1, 400)) to message }
        }

        fun work(task: TaskMessage) {
            if (now + task.handlerTimeoutMs > task.expiresAt) return
            val roll = random.nextInt(100)
            val reject = task.direction == Direction.ACTION && task.step !in applied && roll < 8
            val failBefore = roll in 8..19
            if (!reject && !failBefore) effect(task)
            val outcome = when {
                reject -> Outcome.REJECTED
                roll in 8..29 -> Outcome.FAILED // from 20 up the effect happened and only the report failed
                else -> Outcome.SUCCEEDED
            }
            if (roll in 30..32) return // worker died after the effect
            send(ResultMessage(task.workflowId, task.direction, task.step, task.attempt, outcome))
        }

        fun effect(task: TaskMessage) {
            if (task.direction == Direction.ACTION) {
                if (task.step !in undone) applied += task.step
            } else if (undone.add(task.step)) {
                applied -= task.step
                undoOrder += task.step
            }
        }

        fun verify() {
            val tasks = definition.steps.indices.filter { definition.steps[it].action != null }
            if (state.status == Status.COMPLETED) {
                assertThat(applied).describedAs("seed $seed").containsExactlyElementsOf(tasks)
                assertThat(undone).describedAs("seed $seed").isEmpty()
            } else {
                assertThat(applied).describedAs("seed $seed").isEmpty()
                assertThat(undoOrder).describedAs("seed $seed").isSortedAccordingTo(reverseOrder())
            }
        }

        fun randomDefinition() = workflow("sim", 1) {
            repeat(random.nextInt(1, 6)) { i ->
                if (random.nextInt(4) == 0) wait("s$i", random.nextLong(0, 3_000))
                else step("s$i", "q") {
                    retry = RetryPolicy(maxAttempts = random.nextInt(1, 5), initialBackoffMs = 50, maxBackoffMs = 500)
                    handlerTimeoutMs = 200
                    scheduleToCloseMs = 1_000
                    compensateWith("undo$i", retry = RetryPolicy(maxAttempts = 3, initialBackoffMs = 50, maxBackoffMs = 500), handlerTimeoutMs = 200, scheduleToCloseMs = 1_000)
                }
            }
        }
    }
}
