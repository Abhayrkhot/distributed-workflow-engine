package io.github.abhayrkhot.workflow.demo

import io.github.abhayrkhot.workflow.core.Direction
import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.worker.Task
import io.github.abhayrkhot.workflow.worker.TaskHandler
import io.github.abhayrkhot.workflow.worker.TaskRejectedException
import io.github.abhayrkhot.workflow.worker.Worker
import io.github.abhayrkhot.workflow.worker.WorkerConfig
import io.micrometer.core.instrument.MeterRegistry
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import kotlin.random.Random
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.boot.runApplication
import org.springframework.context.SmartLifecycle
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate

@SpringBootApplication
@ConfigurationPropertiesScan
class DemoApplication

fun main(args: Array<String>) {
    runApplication<DemoApplication>(*args)
}

@ConfigurationProperties("demo")
data class DemoProperties(val services: Set<String>, val kafka: String, val engine: String, val apiKey: String, val failureRate: Double)

@Component("worker")
class OrderServices(
    private val properties: DemoProperties,
    private val jdbc: JdbcTemplate,
    private val tx: TransactionTemplate,
    private val meters: MeterRegistry,
) : SmartLifecycle, HealthIndicator {

    private val log = LoggerFactory.getLogger(OrderServices::class.java)
    private var workers = emptyList<Worker>()

    override fun start() {
        registerWorkflow()
        workers = properties.services.map { service ->
            Worker(WorkerConfig(properties.kafka, service, maxConcurrentTasks = 200), handlers(service), meters).start()
        }
    }

    override fun stop() {
        workers.parallelStream().forEach { it.close() }
        workers = emptyList()
    }

    override fun isRunning() = workers.isNotEmpty()

    override fun health(): Health = (if (workers.isNotEmpty() && workers.all { it.healthy }) Health.up() else Health.down()).build()

    private fun handlers(service: String): Map<String, TaskHandler> {
        val participant = Participant(service, jdbc, tx)
        return when (service) {
            INVENTORY -> mapOf(
                "reserve-stock" to handler { t ->
                    val (sku, n) = t.input["sku"].stringValue() to t.input["quantity"].longValue()
                    participant.apply(t.operationId, sku, n) {
                        if (jdbc.update("UPDATE stock SET available = available - ? WHERE sku = ? AND available >= ?", n, sku, n) == 0) {
                            throw TaskRejectedException("$sku is out of stock")
                        }
                    }
                },
                "release-stock" to handler { t ->
                    val (sku, n) = t.input["sku"].stringValue() to t.input["quantity"].longValue()
                    participant.undo(t.operationId, sku, n) { jdbc.update("UPDATE stock SET available = available + ? WHERE sku = ?", n, sku) }
                },
            )
            PAYMENT -> mapOf(
                "charge-customer" to handler { t ->
                    val (customer, n) = t.input["customer"].stringValue() to t.input["amount"].longValue()
                    participant.apply(t.operationId, customer, n) {
                        if (jdbc.update("UPDATE accounts SET balance = balance - ? WHERE customer = ? AND balance >= ?", n, customer, n) == 0) {
                            throw TaskRejectedException("$customer has insufficient funds")
                        }
                    }
                },
                "refund-customer" to handler { t ->
                    val (customer, n) = t.input["customer"].stringValue() to t.input["amount"].longValue()
                    participant.undo(t.operationId, customer, n) { jdbc.update("UPDATE accounts SET balance = balance + ? WHERE customer = ?", n, customer) }
                },
            )
            SHIPPING -> mapOf(
                "create-shipment" to handler { t ->
                    val destination = t.input["destination"].stringValue()
                    participant.apply(t.operationId, destination, 1) {
                        if (destination == "nowhere") throw TaskRejectedException("no carrier delivers to $destination")
                    }
                },
                "cancel-shipment" to handler { t -> participant.undo(t.operationId, t.input["destination"].stringValue(), 1) {} },
            )
            else -> error("unknown service '$service'")
        }
    }

    private fun handler(block: (Task) -> Unit) = TaskHandler { task ->
        withContext(Dispatchers.IO) {
            val roll = Random.nextDouble()
            if (roll < properties.failureRate / 2) error("injected failure before the change")
            block(task)
            if (roll < properties.failureRate) error("injected failure after the change")
        }
        mapOf("operation" to task.operationId).takeIf { task.direction == Direction.ACTION }
    }

    /** Every service may start first, so each registers the workflow. Repeating it is harmless. */
    private fun registerWorkflow() {
        val request = HttpRequest.newBuilder(URI.create("${properties.engine}/api/v1/definitions"))
            .timeout(Duration.ofSeconds(30))
            .header("Content-Type", "application/json").header("X-Api-Key", properties.apiKey)
            .POST(HttpRequest.BodyPublishers.ofString(Json.mapper.writeValueAsString(orderWorkflow))).build()
        HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build().use { http ->
            repeat(60) {
                val outcome = runCatching { http.send(request, HttpResponse.BodyHandlers.ofString()) }
                val status = outcome.getOrNull()?.statusCode()
                if (status == 200) return
                check(status == null || status >= 500) { "engine refused the order workflow: ${outcome.getOrNull()?.body()}" }
                log.info("engine is not ready yet: {}", status ?: outcome.exceptionOrNull().toString())
                Thread.sleep(1_000)
            }
        }
        error("engine did not become ready")
    }
}
