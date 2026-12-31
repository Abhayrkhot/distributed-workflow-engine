package io.github.abhayrkhot.workflow.bench

import io.github.abhayrkhot.workflow.core.Json
import io.github.abhayrkhot.workflow.core.WorkflowDefinition
import io.github.abhayrkhot.workflow.core.workflow
import io.github.abhayrkhot.workflow.worker.TaskHandler
import io.github.abhayrkhot.workflow.worker.Worker
import io.github.abhayrkhot.workflow.worker.WorkerConfig
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.net.InetAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport
import kotlinx.coroutines.delay

const val QUEUE = "bench"
const val TASK = "work"

fun runWorker(options: Options): Boolean {
    val workMs = options.long("work-ms", 0)
    val worker = Worker(
        WorkerConfig(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), QUEUE, workerId = env("HOSTNAME", "bench"), maxConcurrentTasks = options.int("concurrency", 2_000)),
        mapOf(TASK to TaskHandler { if (workMs > 0) delay(workMs); null }),
        SimpleMeterRegistry(),
    ).start()
    val stopped = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { worker.close(); stopped.countDown() })
    while (worker.healthy && !stopped.await(1, TimeUnit.SECONDS)) Unit
    return false
}

/** Task steps with timers between them. Timers keep many workflows open at once, like real approvals and delays. */
fun runLoad(options: Options): Boolean {
    val run = options.string("run")
    val tasks = options.int("tasks", 5)
    val waitMs = options.long("wait-ms", 0)
    val definition = workflow("bench-$run", 1) {
        repeat(tasks) { i ->
            if (i > 0 && waitMs > 0) wait("wait-$i", waitMs)
            step("task-$i", QUEUE, TASK) {
                handlerTimeoutMs = 10_000
                scheduleToCloseMs = 60_000
                compensateWith("undo")
            }
        }
    }
    val engine = Engine(options.string("engine", "http://localhost:8080"))
    engine.register(definition)
    return engine.startAll(options.int("rate"), options.int("count")) { n -> mapOf("workflow" to definition.name, "businessKey" to "$run-$n", "input" to mapOf("n" to n)) }
}

/** Spreads requests over every address behind the host name. */
class Engine(url: String) {
    private val key = env("WORKFLOW_API_KEY", "")
    private val base = URI.create(url)
    /** Looked up for every request, because a restarted engine can come back with another address. */
    private fun target(n: Int) = InetAddress.getAllByName(base.host).let { "http://${it[n % it.size].hostAddress}:${base.port}" }
    private val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(3)).build()

    fun register(definition: WorkflowDefinition) {
        val (status, body) = post(0, "/api/v1/definitions", Json.mapper.writeValueAsString(definition))
        check(status == 200) { "could not register: $status $body" }
    }

    /**
     * Open loop: requests leave on schedule however slow the answers are. A failed request is repeated with the
     * same business key, as a real client would, so a killed engine must not lose or double a workflow.
     */
    fun startAll(rate: Int, count: Int, body: (Int) -> Map<String, Any>): Boolean {
        val latencies = ConcurrentLinkedQueue<Long>()
        val retries = AtomicLong()
        val failed = AtomicLong()
        val limit = Semaphore(5_000)
        val begin = System.nanoTime()
        Executors.newVirtualThreadPerTaskExecutor().use { pool ->
            for (n in 0 until count) {
                val at = begin + n * 1_000_000_000L / rate
                while (System.nanoTime() < at) LockSupport.parkNanos(at - System.nanoTime())
                limit.acquire()
                pool.submit {
                    try {
                        val json = Json.mapper.writeValueAsString(body(n))
                        for (attempt in 0 until 100) {
                            val status = runCatching { post(n + attempt, "/api/v1/workflows", json).first }.getOrDefault(0)
                            if (status == 201 || status == 200) {
                                latencies += (System.nanoTime() - at) / 1_000_000
                                return@submit
                            }
                            if (status in 400..499) break
                            retries.incrementAndGet()
                            Thread.sleep(200)
                        }
                        failed.incrementAndGet()
                    } finally {
                        limit.release()
                    }
                }
            }
        }
        val seconds = (System.nanoTime() - begin) / 1e9
        println(Json.mapper.writerWithDefaultPrettyPrinter().writeValueAsString(linkedMapOf(
            "started" to latencies.size, "failed" to failed.get(), "retriedRequests" to retries.get(),
            "seconds" to "%.1f".format(seconds), "startsPerSecond" to "%.0f".format(latencies.size / seconds),
            "startLatencyMs" to percentiles(latencies.toLongArray()),
        )))
        return failed.get() == 0L
    }

    private fun post(n: Int, path: String, json: String): Pair<Int, String> {
        val request = HttpRequest.newBuilder(URI.create(target(n) + path)).timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/json").header("X-Api-Key", key).POST(HttpRequest.BodyPublishers.ofString(json)).build()
        return http.send(request, HttpResponse.BodyHandlers.ofString()).let { it.statusCode() to it.body() }
    }
}
