package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Event
import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.ResultMessage
import io.github.abhayrkhot.workflow.core.Topics
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.RetriableException
import org.slf4j.LoggerFactory
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.DataAccessException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.CommonErrorHandler
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.stereotype.Component
import org.springframework.transaction.TransactionException
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.ExponentialBackOff

/** Applies worker results in batches. Offsets are committed after the database, so a crash repeats a batch. */
@Component
class ResultListener(
    private val engine: WorkflowEngine,
    private val kafka: KafkaTemplate<String, ByteArray>,
    private val meters: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(ResultListener::class.java)

    @KafkaListener(id = ID, idIsGroup = false, topics = [Topics.RESULTS])
    fun onResults(records: List<ConsumerRecord<String, ByteArray>>) {
        val readable = records.mapNotNull { r -> parse(r)?.let { r to it } }
        if (readable.isEmpty()) return
        try {
            engine.apply(readable.map { it.second })
        } catch (e: Exception) {
            if (!isPermanent(e)) throw e
            // One result the database refuses must not stop the others.
            for ((record, incoming) in readable) {
                try {
                    engine.apply(listOf(incoming))
                } catch (e: Exception) {
                    if (!isPermanent(e)) throw e
                    deadLetter(record, e)
                }
            }
        }
    }

    private fun parse(record: ConsumerRecord<String, ByteArray>): WorkflowEngine.Incoming? = try {
        val message = Json.mapper.readValue(record.value(), ResultMessage::class.java)
        WorkflowEngine.Incoming(message.workflowId, Event.Result(message), record.value().size)
    } catch (e: Exception) {
        deadLetter(record, e)
        null
    }

    private fun deadLetter(record: ConsumerRecord<String, ByteArray>, cause: Exception) {
        log.warn("result at {}-{}@{} goes to the dead-letter topic", record.topic(), record.partition(), record.offset(), cause)
        kafka.send(Topics.RESULTS_DLQ, record.key(), record.value()).get(30, TimeUnit.SECONDS)
        meters.counter("workflow.results.dead.lettered").increment()
    }

    /**
     * True when repeating cannot help: the database refused the values, or our own code failed on them. Every
     * other database error is retried, also unclassified ones such as "server is read-only" during a failover.
     */
    private fun isPermanent(e: Exception) =
        e is DataIntegrityViolationException || (e !is DataAccessException && e !is TransactionException)

    companion object {
        const val ID = "results"
    }
}

@Configuration
class ListenerErrorHandling {
    /** While the database is down there is nothing better to do than wait, so retries have no limit. */
    @Bean
    fun errorHandler(): CommonErrorHandler =
        ConsumerRestartingErrorHandler(ExponentialBackOff(200, 2.0).apply { maxInterval = 5_000 })
}

/**
 * Spring logs an error from the consumer itself and keeps polling. After some of them, such as a group the broker
 * has forgotten, the client has given up for good and every later poll silently returns nothing. This handler
 * stops the consumers instead, and [Maintenance.reviveListener] starts new ones.
 */
class ConsumerRestartingErrorHandler(backOff: BackOff) : DefaultErrorHandler(backOff) {
    private val log = LoggerFactory.getLogger(ConsumerRestartingErrorHandler::class.java)

    override fun handleOtherException(
        thrownException: Exception,
        consumer: Consumer<*, *>,
        container: MessageListenerContainer,
        batchListener: Boolean,
    ) {
        log.error("result consumer failed", thrownException)
        if (thrownException is KafkaException && thrownException !is RetriableException) container.stopAbnormally {}
    }
}
