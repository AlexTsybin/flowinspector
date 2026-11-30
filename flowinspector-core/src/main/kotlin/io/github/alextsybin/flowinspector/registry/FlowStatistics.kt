package io.github.alextsybin.flowinspector.registry

data class FlowStatistics(
    val flowId: Long,
    val name: String,
    val totalCollections: Long,
    val activeCollections: Int,
    val peakConcurrentCollections: Int,
    val completedCollections: Long,
    val cancelledCollections: Long,
    val failedCollections: Long,
    val totalEmissions: Long,
    val averageCompletedDurationNanos: Long?,
)