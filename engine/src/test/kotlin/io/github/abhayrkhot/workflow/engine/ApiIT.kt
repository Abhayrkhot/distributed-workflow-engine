package io.github.abhayrkhot.workflow.engine

import io.github.abhayrkhot.workflow.core.Json
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.TestPropertySource
import tools.jackson.databind.JsonNode

@TestPropertySource(properties = ["workflow.api-key=secret"])
class ApiIT : IntegrationTest() {
    @LocalServerPort var port = 0
    private val http = HttpClient.newHttpClient()

    private fun call(method: String, path: String, body: String? = null, key: String? = "secret"): Pair<Int, JsonNode?> {
        val request = HttpRequest.newBuilder(URI.create("http://localhost:$port$path")).header("Content-Type", "application/json")
            .method(method, body?.let { HttpRequest.BodyPublishers.ofString(it) } ?: HttpRequest.BodyPublishers.noBody())
        key?.let { request.header("X-Api-Key", it) }
        val response = http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        return response.statusCode() to runCatching { Json.mapper.readTree(response.body()) }.getOrNull()
    }

    private fun definition(task: String = "work") =
        """{"name":"$marker","version":1,"steps":[{"name":"one","action":{"task":"$task","queue":"$marker"}}]}"""

    @Test
    fun `registers, starts once per business key and reports state`() {
        assertThat(call("POST", "/api/v1/definitions", definition()).first).isEqualTo(200)
        assertThat(call("POST", "/api/v1/definitions", definition()).first).isEqualTo(200)
        assertThat(call("POST", "/api/v1/definitions", definition("other")).first).isEqualTo(409)

        val start = """{"workflow":"$marker","businessKey":"k","input":{"a":1}}"""
        val (created, first) = call("POST", "/api/v1/workflows", start)
        val (replayed, second) = call("POST", "/api/v1/workflows", start)
        assertThat(created to replayed).isEqualTo(201 to 200)
        assertThat(second!!["id"]).isEqualTo(first!!["id"])
        assertThat(call("POST", "/api/v1/workflows", """{"workflow":"$marker","businessKey":"k","input":{"a":2}}""").first).isEqualTo(409)

        val id = first["id"].stringValue()
        assertThat(call("GET", "/api/v1/workflows/$id").second!!["workflow"]["currentStep"].stringValue()).isEqualTo("one")
        assertThat(call("GET", "/api/v1/workflows?workflow=$marker&businessKey=k").first).isEqualTo(200)
        assertThat(call("GET", "/api/v1/workflows?status=RUNNING&limit=5").second!!.toString()).contains(id)
        assertThat(call("POST", "/api/v1/workflows/$id/retry").first).isEqualTo(409)
        assertThat(call("POST", "/api/v1/workflows/$id/cancel").first).isEqualTo(200)
        assertThat(call("POST", "/api/v1/workflows/$id/cancel").first).isEqualTo(409)
    }

    @Test
    fun `measures input in bytes and keeps similar business keys apart`() {
        call("POST", "/api/v1/definitions", definition())
        val wide = "\u6f22".repeat(200_000) // 200,000 characters, 600,000 bytes
        assertThat(call("POST", "/api/v1/workflows", """{"workflow":"$marker","businessKey":"wide","input":"$wide"}""").first).isEqualTo(400)
        val ids = listOf("k", "k ", "K").map { call("POST", "/api/v1/workflows", """{"workflow":"$marker","businessKey":"$it"}""").second!!["id"].stringValue() }
        assertThat(ids.toSet()).hasSize(3)
    }

    @Test
    fun `answers bad requests with problem details`() {
        assertThat(call("POST", "/api/v1/workflows", """{"workflow":"missing","businessKey":"k"}""").first).isEqualTo(404)
        assertThat(call("POST", "/api/v1/workflows", "{").first).isEqualTo(400)
        assertThat(call("POST", "/api/v1/workflows", """{"workflow":"x"}""").first).isEqualTo(400)
        assertThat(call("GET", "/api/v1/workflows/not-a-uuid").first).isEqualTo(400)
        val (status, problem) = call("POST", "/api/v1/definitions", """{"name":"$marker","version":1,"steps":[]}""")
        assertThat(status).isEqualTo(400)
        assertThat(problem!!["detail"].stringValue()).contains("at least one step")
    }

    @Test
    fun `needs the key for the API but not for health`() {
        assertThat(call("GET", "/api/v1/dead-letters", key = null).first).isEqualTo(401)
        assertThat(call("GET", "/api/v1/dead-letters", key = "wrong").first).isEqualTo(401)
        assertThat(call("GET", "/actuator/..;/api/v1/dead-letters", key = null).first).isNotEqualTo(200)
        assertThat(call("GET", "/api/v1/dead-letters").first).isEqualTo(200)
        assertThat(call("GET", "/actuator/health/readiness", key = null).first).isEqualTo(200)
        assertThat(call("GET", "/actuator/prometheus", key = null).first).isEqualTo(200)
    }
}
