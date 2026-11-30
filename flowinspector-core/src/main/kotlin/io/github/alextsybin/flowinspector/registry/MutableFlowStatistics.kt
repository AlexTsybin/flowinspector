package io.github.alextsybin.flowinspector.registry

internal class MutableFlowStatistics(
    val flowId: Long,
    val name: String,
) {

    var totalCollections = 0L

    var peakConcurrentCollections = 0

    var completedCollections = 0L
    var cancelledCollections = 0L
    var failedCollections = 0L

    var totalEmissions = 0L

    var totalCompletedDurationNanos = 0L

    val activeCollections = mutableMapOf<Long, Long>()

    fun snapshot(): FlowStatistics =
        FlowStatistics(
            flowId = flowId,
            name = name,
            totalCollections = totalCollections,
            activeCollections = activeCollections.size,
            peakConcurrentCollections =
                peakConcurrentCollections,
            completedCollections = completedCollections,
            cancelledCollections = cancelledCollections,
            failedCollections = failedCollections,
            totalEmissions = totalEmissions,
            averageCompletedDurationNanos =
                if (completedCollections > 0) {
                    totalCompletedDurationNanos /
                            completedCollections
                } else {
                    null
                }
        )
}