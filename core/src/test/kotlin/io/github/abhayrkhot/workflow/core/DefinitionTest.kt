package io.github.abhayrkhot.workflow.core

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatIllegalArgumentException
import org.junit.jupiter.api.Test

class DefinitionTest {

    @Test
    fun `survives a JSON round trip`() {
        val definition = workflow("order", 3) {
            step("reserve", "inventory") { compensateWith("release") }
            wait("pause", 10)
        }
        val json = Json.mapper.writeValueAsString(definition)
        assertThat(Json.mapper.readValue(json, WorkflowDefinition::class.java)).isEqualTo(definition)
        assertThat(definition.queues).containsExactly("inventory")
    }

    @Test
    fun `backoff grows, is capped and never drops below half`() {
        val policy = RetryPolicy(initialBackoffMs = 100, multiplier = 2.0, maxBackoffMs = 1_000)
        assertThat((1..6).map { policy.backoffMs(it, 0.0) }).containsExactly(50, 100, 200, 400, 500, 500)
        assertThat(policy.backoffMs(5_000, 0.5)).isEqualTo(750)
    }

    @Test
    fun `rejects definitions the engine cannot run`() {
        assertThatIllegalArgumentException().isThrownBy { workflow("empty", 1) {} }
        assertThatIllegalArgumentException().isThrownBy { workflow("bad name", 1) { step("a", "q") } }
        assertThatIllegalArgumentException().isThrownBy { workflow("dup", 1) { step("a", "q"); step("a", "q") } }
        assertThatIllegalArgumentException().isThrownBy { workflow("reserved", 1) { step("input", "q") } }
        assertThatIllegalArgumentException().isThrownBy {
            workflow("timeouts", 1) { step("a", "q") { handlerTimeoutMs = 10; scheduleToCloseMs = 10 } }
        }
        assertThatIllegalArgumentException().isThrownBy { workflow("overflow", 1) { wait("w", Long.MAX_VALUE) } }
        assertThatIllegalArgumentException().isThrownBy {
            WorkflowDefinition("neither", 1, listOf(StepSpec("a"))).validate()
        }
    }
}
