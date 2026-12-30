package io.github.abhayrkhot.workflow.worker

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class OffsetTrackerTest {

    @Test
    fun `never moves past an unfinished task`() {
        val tracker = OffsetTracker()
        (10L..13L).forEach(tracker::started)
        assertThat(tracker.advance()).isEqualTo(10)
        tracker.finished(11)
        tracker.finished(12)
        assertThat(tracker.advance()).isNull()
        tracker.finished(10)
        assertThat(tracker.advance()).isEqualTo(13)
        tracker.finished(13)
        assertThat(tracker.advance()).isEqualTo(14)
        assertThat(tracker.advance()).isNull()
    }

    @Test
    fun `has nothing to commit before the first task`() {
        assertThat(OffsetTracker().advance()).isNull()
    }
}
