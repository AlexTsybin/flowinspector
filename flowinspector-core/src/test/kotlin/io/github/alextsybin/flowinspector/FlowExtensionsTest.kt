package io.github.alextsybin.flowinspector

import io.github.alextsybin.flowinspector.event.FlowEvent
import io.github.alextsybin.flowinspector.event.FlowEventType
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import org.junit.Assert.*
import org.junit.Test
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.isActive
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest

@OptIn(ExperimentalCoroutinesApi::class)
class FlowExtensionsTest {

    @Test
    fun `multiple collections have different collection ids`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val source = flow {
                delay(100)
                emit(42)
            }.inspect("TestFlow") {
                events.add(it)
            }

            val first = launch {
                assertEquals(listOf(42), source.toList())
            }

            val second = launch {
                assertEquals(listOf(42), source.toList())
            }

            first.join()
            second.join()

            val started = events.filter {
                it.type == FlowEventType.STARTED
            }

            assertEquals(2, started.size)

            assertEquals(
                1,
                started.map { it.flowId }.distinct().size
            )

            assertEquals(
                2,
                started.map { it.collectionId }.distinct().size
            )

            assertEquals(6, events.size)
        }

    @Test
    fun `inspect does not start upstream without collection`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            var executions = 0

            flow {
                executions++
                emit(42)
            }.inspect("TestFlow") {
                events.add(it)
            }

            assertEquals(0, executions)
            assertTrue(events.isEmpty())
        }

    @Test
    fun `inspect preserves values and their order`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val source = flowOf(1, 2, 3, 4, 5)

            val expected = source.toList()

            val actual = source
                .inspect("TestFlow") {
                    events.add(it)
                }
                .toList()

            assertEquals(expected, actual)

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.EMISSION,
                    FlowEventType.EMISSION,
                    FlowEventType.EMISSION,
                    FlowEventType.EMISSION,
                    FlowEventType.EMISSION,
                    FlowEventType.COMPLETED
                ),
                events.map { it.type }
            )
        }

    @Test
    fun `empty flow completes without emissions`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            emptyFlow<Int>()
                .inspect("EmptyFlow") {
                    events.add(it)
                }
                .collect()

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.COMPLETED
                ),
                events.map { it.type }
            )
        }

    @Test
    fun `upstream exception is recorded and rethrown`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val expected = IllegalStateException("Network error")

            val source = flow {
                emit(1)
                throw expected
            }

            val result = runCatching {
                source
                    .inspect("TestFlow") {
                        events.add(it)
                    }
                    .collect()
            }

            assertSame(expected, result.exceptionOrNull())

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.EMISSION,
                    FlowEventType.FAILED
                ),
                events.map { it.type }
            )

            assertEquals(
                IllegalStateException::class.java.name,
                events.last().errorType
            )
        }

    @Test
    fun `downstream exception is recorded and rethrown`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val expected = IllegalArgumentException("UI error")

            val result = runCatching {
                flowOf(1, 2, 3)
                    .inspect("TestFlow") {
                        events.add(it)
                    }
                    .collect {
                        throw expected
                    }
            }

            assertSame(expected, result.exceptionOrNull())

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.EMISSION,
                    FlowEventType.FAILED
                ),
                events.map { it.type }
            )
        }

    @Test
    fun `collection cancellation is recorded`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val source = flow {
                emit(1)

                awaitCancellation()
            }.inspect("TestFlow") {
                events.add(it)
            }

            val job = launch {
                source.collect()
            }

            runCurrent()

            job.cancelAndJoin()

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.EMISSION,
                    FlowEventType.CANCELLED
                ),
                events.map { it.type }
            )

            assertTrue(job.isCancelled)
        }

    @Test
    fun `first terminates inspected collection`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            val result = flowOf(1, 2, 3)
                .inspect("TestFlow") {
                    events.add(it)
                }
                .first()

            assertEquals(1, result)

            assertEquals(
                listOf(
                    FlowEventType.STARTED,
                    FlowEventType.EMISSION,
                    FlowEventType.CANCELLED
                ),
                events.map { it.type }
            )

            assertTrue(currentCoroutineContext().isActive)

            println(events.last().errorType)
        }

    @Test
    fun `collection ids are unique across dispatchers`() =
        runTest {

            val events =
                java.util.concurrent.ConcurrentLinkedQueue<FlowEvent>()

            val source = flowOf(42)
                .inspect("TestFlow") {
                    events.add(it)
                }

            val jobs = List(1_000) {
                launch(Dispatchers.Default) {
                    source.collect()
                }
            }

            jobs.joinAll()

            val started = events.filter {
                it.type == FlowEventType.STARTED
            }

            assertEquals(1_000, started.size)

            assertEquals(
                1_000,
                started.map { it.collectionId }.toSet().size
            )

            assertEquals(
                1,
                started.map { it.flowId }.toSet().size
            )

            assertEquals(3_000, events.size)
        }

    @Test
    fun `inspector failure does not interrupt flow`() =
        runTest {

            val result = flowOf(1, 2, 3)
                .inspect("TestFlow") {
                    throw IllegalStateException("Inspector error")
                }
                .toList()

            assertEquals(
                listOf(1, 2, 3),
                result
            )
        }

    @Test
    fun `inspector failure does not mask upstream exception`() =
        runTest {

            val expected = IllegalStateException("Upstream error")

            val result = runCatching {
                flow<Int> {
                    emit(1)
                    throw expected
                }.inspect("TestFlow") { event ->
                    if (event.type == FlowEventType.FAILED) {
                        throw IllegalArgumentException(
                            "Inspector error"
                        )
                    }
                }.collect()
            }

            assertSame(expected, result.exceptionOrNull())
        }

    @Test
    fun `global recorder is resolved at collection time`() =
        runTest {

            val events = mutableListOf<FlowEvent>()

            FlowInspector.clearEventSink()

            try {
                val source = flowOf(42)
                    .inspect("TestFlow")

                FlowInspector.setEventSink {
                    events.add(it)
                }

                assertEquals(42, source.single())

                assertEquals(
                    listOf(
                        FlowEventType.STARTED,
                        FlowEventType.EMISSION,
                        FlowEventType.COMPLETED
                    ),
                    events.map { it.type }
                )
            } finally {
                FlowInspector.clearEventSink()
            }
        }

    @Test
    fun `collection keeps its original recorder`() =
        runTest {

            val firstEvents = mutableListOf<FlowEvent>()
            val secondEvents = mutableListOf<FlowEvent>()

            try {
                FlowInspector.setEventSink { event ->

                    firstEvents.add(event)

                    if (event.type == FlowEventType.STARTED) {
                        FlowInspector.setEventSink {
                            secondEvents.add(it)
                        }
                    }
                }

                val source = flowOf(1, 2, 3)
                    .inspect("TestFlow")

                source.toList()

                assertEquals(5, firstEvents.size)
                assertTrue(secondEvents.isEmpty())

                source.toList()

                assertEquals(5, firstEvents.size)
                assertEquals(5, secondEvents.size)

            } finally {
                FlowInspector.clearEventSink()
            }
        }
}