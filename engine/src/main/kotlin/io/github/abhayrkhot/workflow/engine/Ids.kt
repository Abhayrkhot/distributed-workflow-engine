package io.github.abhayrkhot.workflow.engine

import java.nio.ByteBuffer
import java.security.SecureRandom
import java.util.UUID

private val random = SecureRandom()

/** UUIDv7: 48 bits of time, then random bits. */
fun newWorkflowId(now: Long = System.currentTimeMillis()): UUID {
    val high = (now shl 16) or 0x7000L or (random.nextLong() and 0xFFFL)
    val low = (random.nextLong() and 0x3FFFFFFFFFFFFFFFL) or Long.MIN_VALUE
    return UUID(high, low)
}

/** Sorts before every id created at [time] or later. */
fun firstIdAt(time: Long) = UUID(time shl 16, 0)

fun UUID.toBytes(): ByteArray =
    ByteBuffer.allocate(16).putLong(mostSignificantBits).putLong(leastSignificantBits).array()

fun ByteArray.toUuid(): UUID = ByteBuffer.wrap(this).let { UUID(it.long, it.long) }
