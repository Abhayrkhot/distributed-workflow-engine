package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.ResultMessage
import io.github.abhayrkhot.workflow.core.RetryPolicy
import io.github.abhayrkhot.workflow.core.StateMachine
import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.Topics
import io.github.abhayrkhot.workflow.core.workflow
import io.github.abhayrkhot.workflow.worker.TaskHandler
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.delay
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.common.errors.GroupIdNotFoundException
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.CommonErrorHandler
import tools.jackson.databind.node.JsonNodeFactory

/** What the engine does when something is lost, repeated or broken on the way. */
class RecoveryIT : IntegrationTest() {
    @Autowired lateinit var kafkaTemplate: KafkaTemplate<String, ByteArray>
    @Autowired lateinit var machine: StateMachine

    private fun single() = workflow("$marker-one", 1) {
        step("work", marker) { retry = RetryPolicy(maxAttempts = 3, initialBackoffMs = 20); handlerTimeoutMs = 500; scheduleToCloseMs = 1_500 }
    }

    @Test
    fun `an engine that dies between commit and send loses nothing`() {
        val definition = single().also(definitions::register)
        val now = System.currentTimeMillis()
        val state = machine.start(definition, newWorkflowId(), JsonNodeFactory.instance.objectNode(), now).state
        store.insertNew(listOf(NewWorkflow(state, definition.name, 1, marker, ByteArray(32), now)))
        worker(marker, "work" to TaskHandler { null })
        val done = awaitStatus(state.id, Status.COMPLETED)
        assertThat(store.attempts(state.id).single().record.attempt).isEqualTo(1)
        assertThat(done.updatedAt - now).isLessThan(5_000)
    }

    @Test
    fun `a task Kafka lost is run again after its attempt expires`() {
        val definition = single().also(definitions::register)
        val now = System.currentTimeMillis()
        val state = machine.start(definition, newWorkflowId(), JsonNodeFactory.instance.objectNode(), now).state
        store.insertNew(listOf(NewWorkflow(state, definition.name, 1, marker, ByteArray(32), now)))
        store.confirmDispatched(listOf(Confirmation(state, now + 300))) // confirmed, yet no worker ever gets it
        worker(marker, "work" to TaskHandler { null })
        awaitStatus(state.id, Status.COMPLETED)
        assertThat(store.attempts(state.id).map { it.record.outcome }).containsExactly(Outcome.TIMED_OUT, Outcome.SUCCEEDED)
    }

    @Test
    fun `repeated results move the workflow only once`() {
        val definition = workflow("$marker-two", 1) { step("a", marker); step("b", "$marker-idle") }
        val id = start(definition)
        val result = ResultMessage(id, Direction.ACTION, 0, 1, Outcome.SUCCEEDED)
        repeat(20) { kafkaTemplate.send(Topics.RESULTS, id.toString(), Json.mapper.writeValueAsBytes(result)) }
        kafkaTemplate.flush()
        worker(marker, "a" to TaskHandler { null })
        worker("$marker-idle", "b" to TaskHandler { null })
        awaitStatus(id, Status.COMPLETED)
        assertThat(store.attempts(id)).hasSize(2)
    }

    @Test
    fun `unreadable messages go to the dead-letter topics and do not block the rest`() {
        kafkaTemplate.send(Topics.RESULTS, marker, "$marker not json".toByteArray())
        kafkaTemplate.send(Topics.RESULTS, "$marker-null", null)
        val definition = single().also(definitions::register)
        kafkaTemplate.send(Topics.tasks(marker), marker, "$marker not json".toByteArray())
        kafkaTemplate.send(Topics.tasks(marker), "$marker-null", null)
        worker(marker, "work" to TaskHandler { null })
        awaitStatus(start(definition), Status.COMPLETED)
        for (topic in listOf(Topics.RESULTS_DLQ, Topics.tasksDlq(marker))) {
            KafkaReader(kafka.bootstrapServers, topic).use { reader -> reader.await { it.key() == marker } }
            KafkaReader(kafka.bootstrapServers, topic).use { reader -> reader.await { it.key() == "$marker-null" } }
        }
    }

    @Test
    fun `workers joining and leaving under load lose nothing`() {
        val definition = workflow("$marker-load", 1) { step("a", marker); step("b", marker); step("c", marker) }
        definitions.register(definition)
        val executions = ConcurrentHashMap<String, AtomicInteger>()
        val handler = TaskHandler { delay(5); executions.computeIfAbsent(it.idempotencyKey) { AtomicInteger() }.incrementAndGet() }
        val handlers = listOf("a", "b", "c").map { it to handler }.toTypedArray()
        val first = worker(marker, *handlers)
        val ids = Executors.newVirtualThreadPerTaskExecutor().use { pool ->
            (1..1_000).map { n -> pool.submit<UUID> { engine.start(definition.name, 1, "$marker-$n", JsonNodeFactory.instance.objectNode()).workflow.state.id } }.map { it.get(30, TimeUnit.SECONDS) }
        }
        worker(marker, *handlers)
        first.close()
        worker(marker, *handlers)
        await().atMost(Duration.ofSeconds(30)).until { store.list(Status.COMPLETED, null, 2_000).count { it.name == definition.name } == ids.size }
        assertThat(executions).hasSize(3_000)
    }

    @Test
    fun `closing a worker waits for running tasks and commits them`() {
        val definition = single().also(definitions::register)
        val runs = AtomicInteger()
        val handler = TaskHandler { runs.incrementAndGet(); delay(400); null }
        val first = worker(marker, "work" to handler)
        val ids = (1..20).map { start(definition, "$marker-$it") }
        await().until { runs.get() == 20 }
        first.close()
        worker(marker, "work" to handler)
        ids.forEach { awaitStatus(it, Status.COMPLETED) }
        assertThat(runs.get()).isEqualTo(20)
    }

    @Test
    fun `missing topics are created again without a restart`() {
        val definition = single().also(definitions::register)
        AdminClient.create(mapOf<String, Any>("bootstrap.servers" to kafka.bootstrapServers)).use {
            it.deleteTopics(listOf(Topics.tasks(marker), Topics.tasksDlq(marker))).all().get(10, TimeUnit.SECONDS)
        }
        val id = start(definition.copy(version = 1), marker).also { definitions.topicsMissing() }
        worker(marker, "work" to TaskHandler { null })
        awaitStatus(id, Status.COMPLETED, Duration.ofSeconds(45))
    }

    @Test
    fun `Kafka clients are replaced when the broker has forgotten them`() {
        val producer = kafkaTemplate.producerFactory.createProducer()
        val container = listeners.getListenerContainer(ResultListener.ID)!!
        consumerFactory.createConsumer("$marker-unused", null).use {
            errorHandler.handleOtherException(GroupIdNotFoundException("group is gone"), it, container, true)
        }
        assertThat(container.isInExpectedState).isFalse()
        await().atMost(Duration.ofSeconds(20)).until { container.isRunning && container.isInExpectedState }
        await().atMost(Duration.ofSeconds(20)).until { kafkaTemplate.producerFactory.createProducer() !== producer }
        val definition = single().also(definitions::register)
        worker(marker, "work" to TaskHandler { null })
        awaitStatus(start(definition), Status.COMPLETED)
    }

    @Autowired lateinit var listeners: KafkaListenerEndpointRegistry
    @Autowired lateinit var errorHandler: CommonErrorHandler
    @Autowired lateinit var consumerFactory: ConsumerFactory<*, *>

    @Test
    fun `retention deletes finished workflows and keeps the others`() {
        val definition = single().also(definitions::register)
        val old = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(40)
        fun insert(status: Status): UUID {
            val state = machine.start(definition, newWorkflowId(old), JsonNodeFactory.instance.objectNode(), old).state
                .copy(status = status, phase = null, dueAt = null)
            store.insertNew(listOf(NewWorkflow(state, definition.name, 1, "$marker-$status", ByteArray(32), old)))
            return state.id
        }
        val completed = insert(Status.COMPLETED)
        val failed = insert(Status.FAILED)
        maintenance.deleteExpired()
        assertThat(store.find(completed)).isNull()
        assertThat(store.find(failed)).isNotNull()
    }

    @Autowired lateinit var maintenance: Maintenance
}
