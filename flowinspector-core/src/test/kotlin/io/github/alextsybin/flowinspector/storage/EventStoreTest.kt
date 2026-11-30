package io.github.alextsybin.flowinspector.storage

import io.github.alextsybin.flowinspector.event.FlowEvent
import io.github.alextsybin.flowinspector.event.FlowEventType
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import org.junit.Assert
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

        Assert.assertTrue(snapshot.events.isEmpty())
        Assert.assertEquals(0L, snapshot.totalRecorded)
        Assert.assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `events are stored in insertion order`() {
        val store = EventStore(capacity = 3)

        store.record(event(1))
        store.record(event(2))
        store.record(event(3))

        val snapshot = store.snapshot()

        Assert.assertEquals(
            listOf(1L, 2L, 3L),
            snapshot.events.map { it.collectionId }
        )

        Assert.assertEquals(3L, snapshot.totalRecorded)
        Assert.assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `oldest events are evicted on overflow`() {
        val store = EventStore(capacity = 3)

        repeat(5) {
            store.record(event(it.toLong() + 1))
        }

        val snapshot = store.snapshot()

        Assert.assertEquals(
            listOf(3L, 4L, 5L),
            snapshot.events.map { it.collectionId }
        )

        Assert.assertEquals(5L, snapshot.totalRecorded)
        Assert.assertEquals(2L, snapshot.evictedCount)
    }

    @Test
    fun `snapshot is independent of future writes`() {
        val store = EventStore(capacity = 2)

        store.record(event(1))

        val before = store.snapshot()

        store.record(event(2))
        store.record(event(3))

        Assert.assertEquals(
            listOf(1L),
            before.events.map { it.collectionId }
        )

        Assert.assertEquals(1L, before.totalRecorded)

        Assert.assertEquals(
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

        Assert.assertTrue(snapshot.events.isEmpty())
        Assert.assertEquals(0L, snapshot.totalRecorded)
        Assert.assertEquals(0L, snapshot.evictedCount)
    }

    @Test
    fun `revision changes after every modification`() {
        val store = EventStore()

        Assert.assertEquals(0L, store.revision.value)

        store.record(event(1))
        Assert.assertEquals(1L, store.revision.value)

        store.record(event(2))
        Assert.assertEquals(2L, store.revision.value)

        store.clear()
        Assert.assertEquals(3L, store.revision.value)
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

            Assert.assertEquals(100, snapshot.events.size)

            Assert.assertEquals(
                10_000L,
                snapshot.totalRecorded
            )

            Assert.assertEquals(
                9_900L,
                snapshot.evictedCount
            )

            Assert.assertEquals(
                100,
                snapshot.events
                    .map { it.collectionId }
                    .toSet()
                    .size
            )

            Assert.assertEquals(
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

                    Assert.assertTrue(
                        snapshot.events.size <= 100
                    )

                    Assert.assertEquals(
                        snapshot.totalRecorded,
                        snapshot.events.size.toLong() +
                                snapshot.evictedCount
                    )

                    yield()
                }
            }

            joinAll(writer, reader)

            Assert.assertEquals(
                10_000L,
                store.snapshot().totalRecorded
            )
        }
}