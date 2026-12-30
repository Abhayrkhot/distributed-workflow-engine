package io.github.abhayrkhot.workflow.engine

import java.time.Duration
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer

/** Reads a whole topic from the beginning. */
class KafkaReader(bootstrap: String, topic: String) : AutoCloseable {
    private val consumer = KafkaConsumer(mapOf<String, Any>("bootstrap.servers" to bootstrap), StringDeserializer(), ByteArrayDeserializer())

    init {
        val partitions = consumer.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }
        consumer.assign(partitions)
        consumer.seekToBeginning(partitions)
    }

    fun await(match: (ConsumerRecord<String, ByteArray>) -> Boolean): ConsumerRecord<String, ByteArray> {
        val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos()
        while (System.nanoTime() < deadline) consumer.poll(Duration.ofMillis(100)).firstOrNull(match)?.let { return it }
        throw AssertionError("no matching record")
    }

    override fun close() = consumer.close()
}
