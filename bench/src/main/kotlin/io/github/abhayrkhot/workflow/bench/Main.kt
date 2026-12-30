package io.github.abhayrkhot.workflow.bench

import java.sql.Connection
import java.sql.DriverManager
import kotlin.system.exitProcess

/**
 * bench worker         handlers that only wait; measures the engine, not the work
 * bench load           start workflows at a fixed rate
 * bench report         throughput, concurrency and latency of a run, from the engine's own records
 * bench recovery       longest interruption after a process was killed at --at
 * bench orders         start order sagas, some of them impossible
 * bench verify-orders  compare every saga with the books of the services
 */
fun main(args: Array<String>) {
    val options = Options(args.drop(1))
    val ok = when (args.firstOrNull()) {
        "worker" -> runWorker(options)
        "load" -> runLoad(options)
        "report" -> report(options)
        "recovery" -> recovery(options)
        "orders" -> runOrders(options)
        "verify-orders" -> verifyOrders(options)
        else -> error("usage: bench worker|load|report|recovery|orders|verify-orders [--option value]...")
    }
    exitProcess(if (ok) 0 else 1)
}

class Options(args: List<String>) {
    private val values = args.chunked(2).associate { (k, v) -> k.removePrefix("--") to v }
    fun string(name: String, default: String? = null) = values[name] ?: default ?: error("--$name is required")
    fun int(name: String, default: Int? = null) = string(name, default?.toString()).toInt()
    fun long(name: String, default: Long? = null) = string(name, default?.toString()).toLong()
}

fun env(name: String, default: String) = System.getenv(name) ?: default

fun database(schema: String): Connection = DriverManager.getConnection(
    "jdbc:mysql://${env("DB_HOST", "localhost")}:${env("DB_PORT", "3306")}/$schema?allowPublicKeyRetrieval=true&rewriteBatchedStatements=true&useCursorFetch=true&defaultFetchSize=5000",
    env("DB_USER", "workflow"), env("DB_PASSWORD", "workflow"),
)

fun percentiles(values: LongArray): Map<String, Long> {
    if (values.isEmpty()) return emptyMap()
    values.sort()
    fun at(q: Double) = values[minOf(values.size - 1, (q * values.size).toInt())]
    return linkedMapOf("p50" to at(0.50), "p95" to at(0.95), "p99" to at(0.99), "p999" to at(0.999), "max" to values.last())
}
