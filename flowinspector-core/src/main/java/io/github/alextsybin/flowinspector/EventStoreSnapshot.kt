package io.github.alextsybin.flowinspector

data class EventStoreSnapshot(
    val events: List<FlowEvent>,
    val totalRecorded: Long,
    val evictedCount: Long,
    val capacity: Int,
)
