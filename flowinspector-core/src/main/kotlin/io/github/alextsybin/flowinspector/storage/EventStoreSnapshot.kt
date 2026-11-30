package io.github.alextsybin.flowinspector.storage

import io.github.alextsybin.flowinspector.event.FlowEvent

data class EventStoreSnapshot(
    val events: List<FlowEvent>,
    val totalRecorded: Long,
    val evictedCount: Long,
    val capacity: Int,
)