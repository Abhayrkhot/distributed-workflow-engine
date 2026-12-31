package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.Topics
import io.github.abhayrkhot.workflow.core.WorkflowDefinition
import java.util.concurrent.ConcurrentHashMap
import org.apache.kafka.clients.admin.NewTopic
import org.slf4j.LoggerFactory
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/** Definitions never change once registered, so a running workflow keeps the steps it started with. */
@Component
class Definitions(private val jdbc: JdbcTemplate, private val admin: KafkaAdmin, private val properties: EngineProperties) {

    private val log = LoggerFactory.getLogger(Definitions::class.java)
    private val cache = ConcurrentHashMap<Pair<String, Int>, WorkflowDefinition>()

    /** Registering the same definition again is allowed, so services can do it at every start. */
    fun register(definition: WorkflowDefinition) {
        try {
            definition.validate()
        } catch (e: IllegalArgumentException) {
            throw ApiException.invalid(e.message ?: "invalid definition")
        }
        // Topics first: once the definition is visible, its tasks need somewhere to go.
        createTopics(definition.queues)
        try {
            jdbc.update(
                "INSERT INTO workflow_definitions (name, version, spec, created_at) VALUES (?, ?, ?, ?)",
                definition.name, definition.version, Json.mapper.writeValueAsString(definition), System.currentTimeMillis(),
            )
        } catch (e: DuplicateKeyException) {
            if (find(definition.name, definition.version) != definition) {
                throw ApiException.conflict("${definition.name} version ${definition.version} is already registered with different steps")
            }
        }
    }

    @Volatile private var topicsReady = false

    /** Asks for a new check after a topic turned out to be missing. */
    fun topicsMissing() {
        topicsReady = false
    }

    /**
     * Creates what is missing: at startup, when Kafka was not reachable then, and after it lost its data. In
     * the last case open workflows send their tasks again once their attempts expire.
     */
    @Scheduled(fixedDelay = 2_000)
    fun ensureTopics() {
        if (topicsReady) return
        try {
            topicsReady = true
            admin.createOrModifyTopics(*listOf(Topics.RESULTS, Topics.RESULTS_DLQ, Topics.DEAD_TASKS).map(properties::topic).toTypedArray())
            createTopics(
                jdbc.queryForList("SELECT spec FROM workflow_definitions", String::class.java)
                    .flatMap { Json.mapper.readValue(it, WorkflowDefinition::class.java).queues }.toSet(),
            )
        } catch (e: Exception) {
            topicsReady = false
            log.warn("could not check the topics, will try again: {}", e.toString())
        }
    }

    private fun createTopics(queues: Set<String>) {
        if (queues.isEmpty()) return
        admin.createOrModifyTopics(
            *queues.flatMap { listOf(properties.topic(Topics.tasks(it)), properties.topic(Topics.tasksDlq(it))) }.toTypedArray(),
        )
    }

    fun find(name: String, version: Int): WorkflowDefinition? = cache[name to version]
        ?: jdbc.queryForList("SELECT spec FROM workflow_definitions WHERE name = ? AND version = ?", String::class.java, name, version)
            .firstOrNull()
            ?.let { Json.mapper.readValue(it, WorkflowDefinition::class.java) }
            ?.also { cache[name to version] = it }

    fun get(name: String, version: Int): WorkflowDefinition =
        checkNotNull(find(name, version)) { "definition $name version $version is missing" }

    fun latestVersion(name: String): Int? =
        jdbc.queryForObject("SELECT max(version) FROM workflow_definitions WHERE name = ?", Int::class.javaObjectType, name)
}

fun EngineProperties.topic(name: String): NewTopic =
    TopicBuilder.name(name).partitions(topicPartitions).replicas(topicReplicas.toInt()).build()
