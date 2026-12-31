package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.StateMachine
import java.time.Duration
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
class EngineApplication {
    @Bean
    fun stateMachine(properties: EngineProperties) = StateMachine(properties.dispatchGrace.toMillis())

    /** A thread per background job: a slow cleanup or dead-letter relay must not hold up retries and timers. */
    @Bean
    fun taskScheduler() = ThreadPoolTaskScheduler().apply {
        poolSize = 6
        setThreadNamePrefix("job-")
    }
}

fun main(args: Array<String>) {
    runApplication<EngineApplication>(*args)
}

@ConfigurationProperties("workflow")
data class EngineProperties(
    /** Required in the X-Api-Key header when set. */
    val apiKey: String,
    val dispatchGrace: Duration,
    val sweepInterval: Duration,
    val sweepBatchSize: Int,
    val maxContextBytes: Int,
    val topicPartitions: Int,
    val topicReplicas: Short,
    /** Completed and compensated workflows older than this are deleted. */
    val retention: Duration,
) {
    init {
        // Leaves room for the rest of a task message below Kafka's default limit of 1 MB.
        require(maxContextBytes in 1_000..900_000) { "workflow.max-context-bytes must be between 1000 and 900000" }
    }
}
