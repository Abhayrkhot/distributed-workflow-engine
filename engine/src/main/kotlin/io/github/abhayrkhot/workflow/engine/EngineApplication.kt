package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.StateMachine
import java.time.Duration
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
class EngineApplication {
    @Bean
    fun stateMachine(properties: EngineProperties) = StateMachine(properties.dispatchGrace.toMillis())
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
)
