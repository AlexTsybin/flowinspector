package io.github.alextsybin.flowinspector.storage

import io.github.alextsybin.flowinspector.event.FlowEvent
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update

class EventStore(
    private val capacity: Int = 2048,
) {

    init {
        require(capacity > 0) {
            "Capacity must be greater than zero"
        }
    }

    private val lock = Any()

    private val events = ArrayDeque<FlowEvent>()

    private var totalRecorded = 0L
    private var evictedCount = 0L

    private val _revision = MutableStateFlow(0L)
    val revision = _revision.asStateFlow()

    fun record(event: FlowEvent) {
        synchronized(lock) {
            if (events.size == capacity) {
                events.removeFirst()
                evictedCount++
            }

            events.addLast(event)
            totalRecorded++
        }

        notifyChanged()
    }

    fun snapshot(): EventStoreSnapshot =
        synchronized(lock) {
            EventStoreSnapshot(
                events = events.toList(),
                totalRecorded = totalRecorded,
                evictedCount = evictedCount,
                capacity = capacity
            )
        }

    fun clear() {
        synchronized(lock) {
            events.clear()

            totalRecorded = 0L
            evictedCount = 0L
        }

        notifyChanged()
    }

    private fun notifyChanged() {
        _revision.update { it + 1 }
    }
}