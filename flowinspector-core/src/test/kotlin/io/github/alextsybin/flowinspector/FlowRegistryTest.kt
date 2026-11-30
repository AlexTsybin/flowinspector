package io.github.alextsybin.flowinspector

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.Assert.*
import org.junit.Test

class FlowRegistryTest {

    private fun event(
        type: FlowEventType,
        collectionId: Long = 1L,
        flowId: Long = 1L,
        timeMs: Long = 0L
    ): FlowEvent =
        FlowEvent(
            flowId = flowId,
            collectionId = collectionId,
            name = "TestFlow",
            type = type,
            timestampNanos = timeMs * 1_000_000L
        )

    @Test
    fun `completed collection updates statistics`() {

        val registry = FlowRegistry()

        registry.record(
            event(FlowEventType.STARTED)
        )

        registry.record(
            event(FlowEventType.EMISSION)
        )

        registry.record(
            event(
                FlowEventType.COMPLETED,
                timeMs = 1500
            )
        )

        val stats = requireNotNull(registry.snapshot(1L))

        assertEquals(1L, stats.totalCollections)
        assertEquals(0, stats.activeCollections)
        assertEquals(1, stats.peakConcurrentCollections)
        assertEquals(1L, stats.totalEmissions)
        assertEquals(1L, stats.completedCollections)

        assertEquals(
            1_500_000_000L,
            stats.averageCompletedDurationNanos
        )
    }

    @Test
    fun `peak concurrent collections is tracked`() {

        val registry = FlowRegistry()

        registry.record(event(FlowEventType.STARTED, 1))
        registry.record(event(FlowEventType.STARTED, 2))
        registry.record(event(FlowEventType.STARTED, 3))

        registry.record(event(FlowEventType.COMPLETED, 2))
        registry.record(event(FlowEventType.CANCELLED, 3))

        val stats = requireNotNull(registry.snapshot(1L))

        assertEquals(3L, stats.totalCollections)
        assertEquals(1, stats.activeCollections)
        assertEquals(3, stats.peakConcurrentCollections)
        assertEquals(1L, stats.completedCollections)
        assertEquals(1L, stats.cancelledCollections)
    }

    @Test
    fun `invalid lifecycle events do not corrupt counters`() {

        val registry = FlowRegistry()

        registry.record(event(FlowEventType.COMPLETED, 99))

        assertNull(registry.snapshot(1L))

        registry.record(event(FlowEventType.STARTED, 1))
        registry.record(event(FlowEventType.STARTED, 1))

        registry.record(event(FlowEventType.COMPLETED, 1))
        registry.record(event(FlowEventType.COMPLETED, 1))

        registry.record(event(FlowEventType.EMISSION, 1))

        val stats = requireNotNull(registry.snapshot(1L))

        assertEquals(1L, stats.totalCollections)
        assertEquals(1L, stats.completedCollections)
        assertEquals(0, stats.activeCollections)
        assertEquals(0L, stats.totalEmissions)
    }

    @Test
    fun `average duration includes only completed collections`() {

        val registry = FlowRegistry()

        registry.record(
            event(FlowEventType.STARTED, 1, timeMs = 0)
        )

        registry.record(
            event(FlowEventType.COMPLETED, 1, timeMs = 1000)
        )

        registry.record(
            event(FlowEventType.STARTED, 2, timeMs = 2000)
        )

        registry.record(
            event(FlowEventType.COMPLETED, 2, timeMs = 4000)
        )

        registry.record(
            event(FlowEventType.STARTED, 3, timeMs = 5000)
        )

        registry.record(
            event(FlowEventType.FAILED, 3, timeMs = 15000)
        )

        val stats = requireNotNull(registry.snapshot(1L))

        assertEquals(2L, stats.completedCollections)
        assertEquals(1L, stats.failedCollections)

        assertEquals(
            1_500_000_000L,
            stats.averageCompletedDurationNanos
        )
    }

    @Test
    fun `flows with same name have independent statistics`() {

        val registry = FlowRegistry()

        registry.record(
            event(FlowEventType.STARTED, flowId = 1)
        )

        registry.record(
            event(FlowEventType.STARTED, flowId = 2)
        )

        registry.record(
            event(FlowEventType.COMPLETED, flowId = 1)
        )

        assertEquals(2, registry.snapshot().size)

        assertEquals(
            0,
            registry.snapshot(1L)?.activeCollections
        )

        assertEquals(
            1,
            registry.snapshot(2L)?.activeCollections
        )
    }

    @Test
    fun `registry survives event store eviction`() {

        val registry = FlowRegistry()
        val store = EventStore(capacity = 3)

        fun record(event: FlowEvent) {
            registry.record(event)
            store.record(event)
        }

        record(event(FlowEventType.STARTED))

        repeat(100) {
            record(event(FlowEventType.EMISSION))
        }

        assertEquals(3, store.snapshot().events.size)
        assertEquals(98L, store.snapshot().evictedCount)

        assertTrue(
            store.snapshot().events.none {
                it.type == FlowEventType.STARTED
            }
        )

        val stats = requireNotNull(registry.snapshot(1L))

        assertEquals(1, stats.activeCollections)
        assertEquals(100L, stats.totalEmissions)
    }

    @Test
    fun `concurrent collections produce consistent statistics`() =
        runTest {

            val registry = FlowRegistry()

            val jobs = List(1_000) { index ->

                launch(Dispatchers.Default) {

                    val id = index.toLong()

                    registry.record(
                        event(FlowEventType.STARTED, id)
                    )

                    repeat(10) {
                        registry.record(
                            event(FlowEventType.EMISSION, id)
                        )
                    }

                    registry.record(
                        event(FlowEventType.COMPLETED, id)
                    )
                }
            }

            jobs.joinAll()

            val stats = requireNotNull(registry.snapshot(1L))

            assertEquals(1_000L, stats.totalCollections)
            assertEquals(1_000L, stats.completedCollections)
            assertEquals(10_000L, stats.totalEmissions)
            assertEquals(0, stats.activeCollections)

            assertTrue(
                stats.peakConcurrentCollections in 1..1_000
            )
        }

    private fun assertInvariants(stats: FlowStatistics) {

        assertEquals(
            stats.totalCollections,
            stats.activeCollections.toLong() +
                    stats.completedCollections +
                    stats.cancelledCollections +
                    stats.failedCollections
        )

        assertTrue(stats.activeCollections >= 0)

        assertTrue(
            stats.peakConcurrentCollections >=
                    stats.activeCollections
        )

        assertTrue(
            stats.totalCollections >=
                    stats.peakConcurrentCollections
        )
    }
}