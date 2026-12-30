package io.github.abhayrkhot.workflow.worker

import java.util.TreeSet

/**
 * Tasks of one partition finish in any order, but Kafka stores a single offset per partition. The offset
 * that is safe to commit is the oldest unfinished one: after a crash everything from there is delivered again.
 */
internal class OffsetTracker {
    private val running = TreeSet<Long>()
    private var next = -1L
    private var committed = -1L

    @Synchronized
    fun started(offset: Long) {
        running += offset
        next = offset + 1
    }

    @Synchronized
    fun finished(offset: Long) {
        running -= offset
    }

    /** The offset to commit, or null when nothing moved since the last call. */
    @Synchronized
    fun advance(): Long? {
        val safe = if (running.isEmpty()) next else running.first()
        if (safe <= committed || safe < 0) return null
        committed = safe
        return safe
    }
}
