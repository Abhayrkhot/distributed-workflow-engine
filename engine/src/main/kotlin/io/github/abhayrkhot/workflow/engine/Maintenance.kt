package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.Topics
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import org.slf4j.LoggerFactory
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate

/** Background jobs. Every engine instance runs them; row locks keep the instances apart. */
@Component
class Maintenance(
    private val engine: WorkflowEngine,
    private val store: WorkflowStore,
    private val kafka: KafkaTemplate<String, ByteArray>,
    private val tx: TransactionTemplate,
    private val properties: EngineProperties,
    private val listeners: KafkaListenerEndpointRegistry,
    meters: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(Maintenance::class.java)
    private val open = meters.gauge("workflow.open", AtomicLong())!!

    /** Resends, retries, timers and timeouts. */
    @Scheduled(fixedDelayString = "\${workflow.sweep-interval}")
    fun sweep() = guarded("sweep") {
        while (engine.sweep(properties.sweepBatchSize) >= properties.sweepBatchSize / 2) Unit
    }

    @Scheduled(fixedDelay = 1_000)
    fun relayDeadLetters() = guarded("dead-letter relay") {
        do {
            val sent = tx.execute {
                val letters = store.lockUnpublishedDeadLetters(RELAY_BATCH)
                if (letters.isNotEmpty()) {
                    val sends = letters.map { kafka.send(Topics.DEAD_TASKS, it.workflowId.toString(), Json.mapper.writeValueAsBytes(it)) }
                    CompletableFuture.allOf(*sends.toTypedArray()).get(30, TimeUnit.SECONDS)
                    store.markPublished(letters.map { it.id }, System.currentTimeMillis())
                }
                letters.size
            }
        } while (sent == RELAY_BATCH)
    }

    @Scheduled(initialDelay = 60_000, fixedDelay = 600_000)
    fun deleteExpired() = guarded("retention") {
        val cutoff = System.currentTimeMillis() - properties.retention.toMillis()
        do {
            val deleted = tx.execute {
                store.lockExpired(cutoff, DELETE_BATCH).also { if (it.isNotEmpty()) store.delete(it) }.size
            }
        } while (deleted == DELETE_BATCH)
    }

    /**
     * The Kafka client gives a consumer up for good on some errors, such as a group the broker has forgotten
     * after losing its data. Without new consumers this engine would run on without reading any result. The
     * producer is replaced too, because such a broker hands out its id a second time and then takes new messages
     * for repeated ones.
     */
    @Scheduled(fixedDelay = 1_000)
    fun reviveListener() = guarded("listener check") {
        val container = listeners.getListenerContainer(ResultListener.ID) ?: return@guarded
        if (!container.isInExpectedState) {
            log.error("the result consumers stopped unexpectedly, starting them again")
            container.stop()
            container.start()
            kafka.producerFactory.reset()
        }
    }

    @Scheduled(fixedDelay = 5_000)
    fun countOpen() = guarded("open workflow count") { open.set(store.countOpen()) }

    private fun guarded(job: String, block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            log.warn("{} failed, will run again: {}", job, e.toString())
        }
    }

    private companion object {
        const val RELAY_BATCH = 100
        const val DELETE_BATCH = 500
    }
}
