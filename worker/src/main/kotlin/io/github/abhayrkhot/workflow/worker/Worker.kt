package io.github.abhayrkhot.workflow.worker

import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.Outcome
import io.github.abhayrkhot.workflow.core.ResultMessage
import io.github.abhayrkhot.workflow.core.TaskMessage
import io.github.abhayrkhot.workflow.core.Topics
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.coroutines.resume
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.consumer.CloseOptions
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RecordTooLargeException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import tools.jackson.databind.JsonNode

/**
 * Runs one task. Delivery is at least once, so a handler has to be idempotent on [Task.idempotencyKey], and a
 * compensation has to succeed when its action never happened and block the action if it arrives later.
 *
 * Return any value Jackson can write. Throw [TaskRejectedException] for a definite "no" that must not be
 * retried; any other exception is retried with backoff. Handlers run on [Dispatchers.Default], so wrap
 * blocking calls in `withContext(Dispatchers.IO)`.
 */
fun interface TaskHandler {
    suspend fun handle(task: Task): Any?
}

class TaskRejectedException(message: String) : RuntimeException(message)

class Task internal constructor(private val message: TaskMessage) {
    val workflowId: UUID get() = message.workflowId
    val name: String get() = message.task
    val direction: Direction get() = message.direction
    val attempt: Int get() = message.attempt
    val idempotencyKey: String get() = message.idempotencyKey()
    /** Shared by a step's action and its compensation. */
    val operationId: String get() = "${message.workflowId}:${message.stepName}"
    val input: JsonNode get() = message.context.path("input")

    fun outputOf(step: String): JsonNode = message.context.path(step)
}

data class WorkerConfig(
    val bootstrapServers: String,
    val queue: String,
    val workerId: String = "$queue-${UUID.randomUUID().toString().take(8)}",
    /** Tasks in progress at once. Intake pauses at the limit, which leaves the rest for other workers. */
    val maxConcurrentTasks: Int = 500,
    val shutdownGraceMs: Long = 20_000,
    /** Extra Kafka client settings, such as security. */
    val kafkaProperties: Map<String, Any> = emptyMap(),
)

/**
 * Pulls tasks of one queue from Kafka and reports results.
 *
 * An offset is committed only after the result is stored in Kafka. If this process dies, Kafka notices the
 * missing heartbeats and hands its unfinished tasks to another worker of the same queue.
 */
class Worker(
    private val config: WorkerConfig,
    private val handlers: Map<String, TaskHandler>,
    private val meters: MeterRegistry,
) : AutoCloseable {

    private val log = LoggerFactory.getLogger(Worker::class.java)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val trackers = ConcurrentHashMap<TopicPartition, OffsetTracker>()
    private val running = AtomicInteger()

    @Volatile private var stopping = false
    @Volatile private var alive = false
    /** Only touched by the poll thread, because KafkaConsumer is not thread safe. */
    private var consumer = newConsumer()
    @Volatile private var producer = newProducer()
    private val poller = thread(start = false, name = "worker-${config.queue}") { pollLoop() }

    init {
        meters.gauge("workflow.worker.running", listOf(Tag.of("queue", config.queue)), running)
    }

    /** False once the poll loop has ended, so a health check can restart the process. */
    val healthy: Boolean get() = alive

    fun start(): Worker {
        alive = true
        poller.start()
        return this
    }

    /** Stops taking tasks, lets running ones finish within the grace period and commits what is done. */
    override fun close() {
        stopping = true
        poller.join(config.shutdownGraceMs + 10_000)
        scope.cancel()
        producer.close(Duration.ofSeconds(5))
    }

    /**
     * Starts over with new clients when Kafka's client gives the consumer up, which it does for example when the broker has
     * forgotten the group after losing its data. Unfinished tasks are then delivered again. The producer has to go
     * too: such a broker also hands out producer ids from the beginning again, and with an id in use twice it
     * takes new messages for repeated ones and drops them.
     */
    private fun pollLoop() {
        var pause = 500L
        while (!stopping) {
            val started = System.nanoTime()
            try {
                consume()
            } catch (e: Exception) {
                log.error("consumer of worker {} failed, starting a new one", config.workerId, e)
                meters.counter("workflow.worker.consumer.failures", "queue", config.queue).increment()
                closeConsumer()
                trackers.clear()
                // Results still in the old producer fail when it closes, and publish() repeats them on the new one.
                val old = producer
                producer = newProducer()
                old.close(Duration.ofSeconds(1))
                pause = if (System.nanoTime() - started > STABLE_NANOS) 500 else minOf(pause * 2, 10_000)
                Thread.sleep(pause)
                consumer = newConsumer()
            }
        }
        drain()
        alive = false
    }

    private fun consume() {
        consumer.subscribe(listOf(Topics.tasks(config.queue)), Rebalance())
        var lastCommit = 0L
        while (!stopping) {
            if (running.get() >= config.maxConcurrentTasks) consumer.pause(consumer.assignment())
            else consumer.resume(consumer.paused())
            for (record in consumer.poll(POLL)) launchTask(record)
            val now = System.nanoTime()
            if (now - lastCommit > COMMIT_INTERVAL_NANOS) {
                lastCommit = now
                commitProgress(trackers, sync = false)
            }
        }
    }

    private fun newConsumer() = KafkaConsumer(consumerProperties(), StringDeserializer(), ByteArrayDeserializer())

    private fun newProducer() = KafkaProducer(producerProperties(), StringSerializer(), ByteArraySerializer())

    private fun closeConsumer() {
        try {
            consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)))
        } catch (e: Exception) {
            log.debug("closing the consumer failed", e)
        }
    }

    /** Keeps polling with every partition paused so the group does not take the partitions away meanwhile. */
    private fun drain() {
        try {
            val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.shutdownGraceMs)
            while (running.get() > 0 && System.nanoTime() < deadline) {
                consumer.pause(consumer.assignment())
                consumer.poll(POLL)
            }
            if (running.get() > 0) log.warn("{} tasks still running at shutdown; another worker will repeat them", running.get())
            commitProgress(trackers, sync = true)
        } catch (e: Exception) {
            log.warn("could not commit on shutdown; finished tasks may be repeated", e)
        } finally {
            closeConsumer()
        }
    }

    private fun launchTask(record: ConsumerRecord<String, ByteArray>) {
        val tracker = trackers.computeIfAbsent(TopicPartition(record.topic(), record.partition())) { OffsetTracker() }
        tracker.started(record.offset())
        running.incrementAndGet()
        scope.launch {
            try {
                process(record)
                tracker.finished(record.offset())
            } finally {
                running.decrementAndGet()
            }
        }
    }

    private suspend fun process(record: ConsumerRecord<String, ByteArray>) {
        val message = try {
            Json.mapper.readValue(requireNotNull(record.value()) { "empty message" }, TaskMessage::class.java)
        } catch (e: Exception) {
            log.warn("unreadable task at {}-{}@{}", record.topic(), record.partition(), record.offset(), e)
            meters.counter("workflow.worker.unreadable", "queue", config.queue).increment()
            return publish(Topics.tasksDlq(config.queue), record.key(), record.value())
        }
        val startedAt = System.currentTimeMillis()
        if (startedAt + message.handlerTimeoutMs > message.expiresAt) {
            // The engine gives this attempt up before the handler could finish and starts another one.
            meters.counter("workflow.worker.expired", "queue", config.queue).increment()
            return
        }
        val base = ResultMessage(
            message.workflowId, message.direction, message.step, message.attempt, Outcome.SUCCEEDED,
            workerId = config.workerId, startedAt = startedAt,
        )
        val result = try {
            val handler = handlers[message.task] ?: error("no handler for task '${message.task}' on queue '${config.queue}'")
            val output = withTimeout(message.handlerTimeoutMs) { handler.handle(Task(message)) }
            base.copy(output = output?.let { Json.mapper.valueToTree<JsonNode>(it) })
        } catch (e: TaskRejectedException) {
            base.copy(outcome = Outcome.REJECTED, error = describe(e))
        } catch (e: TimeoutCancellationException) {
            base.copy(outcome = Outcome.TIMED_OUT, error = "handler exceeded ${message.handlerTimeoutMs} ms")
        } catch (e: Throwable) {
            // Cancelled by our own shutdown: report nothing, so another worker repeats the task. A handler can
            // also end this way because something it waited for was cancelled, which is an ordinary failure.
            currentCoroutineContext().ensureActive()
            base.copy(outcome = Outcome.FAILED, error = describe(e))
        }
        val finishedAt = System.currentTimeMillis()
        Timer.builder("workflow.worker.tasks").tags("queue", config.queue, "task", message.task, "outcome", result.outcome.name)
            .register(meters).record(finishedAt - startedAt, TimeUnit.MILLISECONDS)
        publish(Topics.RESULTS, record.key(), Json.mapper.writeValueAsBytes(result.copy(finishedAt = finishedAt)))
    }

    /** Returns once Kafka stored the message. Retries without limit: the task is not done before that. */
    private suspend fun publish(topic: String, key: String?, value: ByteArray?) {
        var pause = 100L
        while (true) {
            val failure = suspendCancellableCoroutine<Exception?> { continuation ->
                try {
                    producer.send(ProducerRecord(topic, key, value)) { _, e -> continuation.resume(e) }
                } catch (e: Exception) {
                    continuation.resume(e)
                }
            } ?: return
            if (failure is RecordTooLargeException) return publishTooLarge(topic, key, value, failure)
            log.warn("could not publish to {}, will retry: {}", topic, failure.toString())
            delay(pause)
            pause = minOf(pause * 2, 5_000)
        }
    }

    /** A result Kafka will never take must not block the partition, so report the task as failed instead. */
    private suspend fun publishTooLarge(topic: String, key: String?, value: ByteArray?, cause: Exception) {
        if (topic != Topics.RESULTS || value == null) {
            log.error("dropping a message of {} bytes that {} does not accept", value?.size, topic, cause)
            return
        }
        val result = Json.mapper.readValue(value, ResultMessage::class.java)
        publish(topic, key, Json.mapper.writeValueAsBytes(result.copy(outcome = Outcome.FAILED, output = null, error = "task output is too large")))
    }

    private fun commitProgress(from: Map<TopicPartition, OffsetTracker>, sync: Boolean) {
        val offsets = HashMap<TopicPartition, OffsetAndMetadata>()
        for ((partition, tracker) in from) tracker.advance()?.let { offsets[partition] = OffsetAndMetadata(it) }
        if (offsets.isEmpty()) return
        if (sync) consumer.commitSync(offsets, Duration.ofSeconds(5))
        else consumer.commitAsync(offsets) { _, e -> if (e != null) log.warn("offset commit failed: {}", e.toString()) }
    }

    private inner class Rebalance : ConsumerRebalanceListener {
        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) = Unit

        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            val revoked = partitions.mapNotNull { p -> trackers.remove(p)?.let { p to it } }.toMap()
            try {
                commitProgress(revoked, sync = true)
            } catch (e: Exception) {
                log.warn("could not commit revoked partitions; their finished tasks may be repeated: {}", e.toString())
            }
        }

        override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
            partitions.forEach { trackers.remove(it) }
        }
    }

    private fun describe(e: Throwable) = (e.message ?: e.javaClass.name).take(1_000)

    private fun consumerProperties(): Map<String, Any> = mapOf<String, Any>(
        ConsumerConfig.GROUP_ID_CONFIG to "workflow-worker-${config.queue}",
        ConsumerConfig.GROUP_PROTOCOL_CONFIG to "consumer",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG to minOf(500, config.maxConcurrentTasks),
    ) + common()

    private fun producerProperties(): Map<String, Any> = mapOf<String, Any>(
        ProducerConfig.ACKS_CONFIG to "all",
        ProducerConfig.LINGER_MS_CONFIG to 2,
        ProducerConfig.COMPRESSION_TYPE_CONFIG to "lz4",
    ) + common()

    private fun common(): Map<String, Any> = config.kafkaProperties +
        mapOf("bootstrap.servers" to config.bootstrapServers, "client.id" to config.workerId)

    private companion object {
        val POLL: Duration = Duration.ofMillis(20)
        const val COMMIT_INTERVAL_NANOS = 100_000_000L
        const val STABLE_NANOS = 60_000_000_000L
    }
}
