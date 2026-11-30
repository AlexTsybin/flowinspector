package io.github.alextsybin.flowinspector.registry

import io.github.alextsybin.flowinspector.event.FlowEvent
import io.github.alextsybin.flowinspector.event.FlowEventType

class FlowRegistry {

    private val lock = Any()

    private val flows =
        mutableMapOf<Long, MutableFlowStatistics>()

    fun record(event: FlowEvent) {
        synchronized(lock) {
            when (event.type) {

                FlowEventType.STARTED ->
                    onStarted(event)

                FlowEventType.EMISSION ->
                    onEmission(event)

                FlowEventType.COMPLETED,
                FlowEventType.CANCELLED,
                FlowEventType.FAILED ->
                    onFinished(event)
            }
        }
    }

    private fun onStarted(event: FlowEvent) {

        val stats = flows.getOrPut(event.flowId) {
            MutableFlowStatistics(
                flowId = event.flowId,
                name = event.name
            )
        }

        if (event.collectionId in stats.activeCollections) {
            return
        }

        stats.activeCollections[event.collectionId] =
            event.timestampNanos

        stats.totalCollections++

        stats.peakConcurrentCollections = maxOf(
            stats.peakConcurrentCollections,
            stats.activeCollections.size
        )
    }

    private fun onEmission(event: FlowEvent) {

        val stats = flows[event.flowId] ?: return

        if (event.collectionId !in stats.activeCollections) {
            return
        }

        stats.totalEmissions++
    }

    private fun onFinished(event: FlowEvent) {

        val stats = flows[event.flowId] ?: return

        val startedAt = stats.activeCollections
            .remove(event.collectionId) ?: return

        when (event.type) {

            FlowEventType.COMPLETED -> {
                stats.completedCollections++

                val duration =
                    event.timestampNanos - startedAt

                stats.totalCompletedDurationNanos += duration
            }

            FlowEventType.CANCELLED -> {
                stats.cancelledCollections++
            }

            FlowEventType.FAILED -> {
                stats.failedCollections++
            }

            else -> Unit
        }
    }

    fun snapshot(): List<FlowStatistics> =
        synchronized(lock) {
            flows.values.map { it.snapshot() }
        }

    fun snapshot(flowId: Long): FlowStatistics? =
        synchronized(lock) {
            flows[flowId]?.snapshot()
        }
}