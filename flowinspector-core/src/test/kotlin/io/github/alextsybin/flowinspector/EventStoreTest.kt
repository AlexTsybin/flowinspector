package io.github.alextsybin.flowinspector

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class EventStoreTest {

    private fun event(id: Long): FlowEvent =
        FlowEvent(
            flowId = 1L,
            collectionId = id,
            name = "TestFlow",
            type = FlowEventType.EMISSION
        )

    @Test
    fun `store is initially empty`() {
        val store = EventStore(capacity = 3)

        val snapshot = store.snapshot()

        assertTrue(snapshot.events.isEmpty())
        assertEquals(0L, snapshot.totalRecorded)
        assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `events are stored in insertion order`() {
        val store = EventStore(capacity = 3)

        store.record(event(1))
        store.record(event(2))
        store.record(event(3))

        val snapshot = store.snapshot()

        assertEquals(
            listOf(1L, 2L, 3L),
            snapshot.events.map { it.collectionId }
        )

        assertEquals(3L, snapshot.totalRecorded)
        assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `oldest events are evicted on overflow`() {
        val store = EventStore(capacity = 3)

        repeat(5) {
            store.record(event(it.toLong() + 1))
        }

        val snapshot = store.snapshot()

        assertEquals(
            listOf(3L, 4L, 5L),
            snapshot.events.map { it.collectionId }
        )

        assertEquals(5L, snapshot.totalRecorded)
        assertEquals(2L, snapshot.evictedCount)
    }

    @Test
    fun `snapshot is independent of future writes`() {
        val store = EventStore(capacity = 2)

        store.record(event(1))

        val before = store.snapshot()

        store.record(event(2))
        store.record(event(3))

        assertEquals(
            listOf(1L),
            before.events.map { it.collectionId }
        )

        assertEquals(1L, before.totalRecorded)

        assertEquals(
            listOf(2L, 3L),
            store.snapshot().events.map {
                it.collectionId
            }
        )
    }

    @Test
    fun `clear resets history and statistics`() {
        val store = EventStore(capacity = 1)

        store.record(event(1))
        store.record(event(2))

        store.clear()

        val snapshot = store.snapshot()

        assertTrue(snapshot.events.isEmpty())
        assertEquals(0L, snapshot.totalRecorded)
        assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `revision changes after every modification`() {
        val store = EventStore()

        assertEquals(0L, store.revision.value)

        store.record(event(1))
        assertEquals(1L, store.revision.value)

        store.record(event(2))
        assertEquals(2L, store.revision.value)

        store.clear()
        assertEquals(3L, store.revision.value)
    }

    @Test(expected = IllegalArgumentException::class)
    fun `capacity must be positive`() {
        EventStore(capacity = 0)
    }

    @Test
    fun `concurrent writes respect capacity and counters`() =
        runTest {

            val store = EventStore(capacity = 100)

            val jobs = List(10) { workerId ->
                launch(Dispatchers.Default) {

                    repeat(1_000) { index ->

                        val id =
                            workerId * 1_000L + index

                        store.record(event(id))
                    }
                }
            }

            jobs.joinAll()

            val snapshot = store.snapshot()

            assertEquals(100, snapshot.events.size)

            assertEquals(
                10_000L,
                snapshot.totalRecorded
            )

            assertEquals(
                9_900L,
                snapshot.evictedCount
            )

            assertEquals(
                100,
                snapshot.events
                    .map { it.collectionId }
                    .toSet()
                    .size
            )

            assertEquals(
                10_000L,
                store.revision.value
            )
        }

    @Test
    fun `snapshots remain consistent during concurrent writes`() =
        runTest {

            val store = EventStore(capacity = 100)

            val writer = launch(Dispatchers.Default) {
                repeat(10_000) {
                    store.record(event(it.toLong()))
                }
            }

            val reader = launch(Dispatchers.Default) {

                repeat(1_000) {
                    val snapshot = store.snapshot()

                    assertTrue(
                        snapshot.events.size <= 100
                    )

                    assertEquals(
                        snapshot.totalRecorded,
                        snapshot.events.size.toLong() +
                                snapshot.evictedCount
                    )

                    yield()
                }
            }

            joinAll(writer, reader)

            assertEquals(
                10_000L,
                store.snapshot().totalRecorded
            )
        }
}