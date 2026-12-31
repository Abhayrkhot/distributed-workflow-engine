package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Status
import io.github.abhayrkhot.workflow.core.WorkflowDefinition
import io.github.abhayrkhot.workflow.worker.TaskHandler
import io.github.abhayrkhot.workflow.worker.Worker
import io.github.abhayrkhot.workflow.worker.WorkerConfig
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.time.Duration
import java.util.UUID
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.mysql.MySQLContainer
import tools.jackson.databind.JsonNode
import tools.jackson.databind.node.JsonNodeFactory

/** The real engine against real MySQL and Kafka, which all test classes share. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = ["workflow.topic-partitions=4"])
abstract class IntegrationTest {
    @Autowired lateinit var engine: WorkflowEngine
    @Autowired lateinit var store: WorkflowStore
    @Autowired lateinit var definitions: Definitions
    @Autowired lateinit var jdbc: JdbcTemplate

    private val workers = mutableListOf<Worker>()

    /** Unique per test, so tests can share the containers. */
    protected val marker = "t" + UUID.randomUUID().toString().take(8)

    protected fun worker(queue: String, vararg handlers: Pair<String, TaskHandler>, concurrency: Int = 50): Worker =
        Worker(WorkerConfig(kafka.bootstrapServers, queue, maxConcurrentTasks = concurrency), handlers.toMap(), SimpleMeterRegistry())
            .start().also { workers += it }

    protected fun start(definition: WorkflowDefinition, key: String = marker, input: JsonNode = JsonNodeFactory.instance.objectNode()): UUID {
        definitions.register(definition)
        return engine.start(definition.name, definition.version, key, input).workflow.state.id
    }

    protected fun awaitStatus(id: UUID, status: Status, timeout: Duration = Duration.ofSeconds(20)): StoredWorkflow {
        await().atMost(timeout).pollInterval(Duration.ofMillis(50)).until { store.find(id)!!.state.status == status }
        return store.find(id)!!
    }

    @AfterEach
    fun stopWorkers() = workers.parallelStream().forEach { it.close() }

    companion object {
        val mysql: MySQLContainer = MySQLContainer("mysql:8.4.13").withDatabaseName("workflow").withUsername("workflow").withPassword("workflow").withStartupTimeout(Duration.ofMinutes(3))
        val kafka: KafkaContainer = KafkaContainer("apache/kafka:4.2.2")
            .withEnv("KAFKA_GROUP_CONSUMER_MIN_SESSION_TIMEOUT_MS", "1000")
            .withEnv("KAFKA_GROUP_CONSUMER_SESSION_TIMEOUT_MS", "1200")
            .withEnv("KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS", "100")
            .withEnv("KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS", "300")
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .withStartupTimeout(Duration.ofMinutes(3))
            .withStartupAttempts(3) // on CI runners the start script sometimes fails with "text file busy" (exit 126)

        init {
            Startables.deepStart(mysql, kafka).join()
        }

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url") { mysql.jdbcUrl + "?rewriteBatchedStatements=true&connectionTimeZone=UTC&sessionVariables=wait_timeout=60,innodb_lock_wait_timeout=10" }
            registry.add("spring.datasource.username") { mysql.username }
            registry.add("spring.datasource.password") { mysql.password }
            registry.add("spring.kafka.bootstrap-servers") { kafka.bootstrapServers }
        }
    }
}
