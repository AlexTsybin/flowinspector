package io.github.alextsybin.flowinspector.event

enum class FlowEventType {
    STARTED,
    EMISSION,
    COMPLETED,
    CANCELLED,
    FAILED
}

data class FlowEvent(
    val flowId: Long,
    val collectionId: Long,
    val name: String,
    val type: FlowEventType,
    val timestampNanos: Long = System.nanoTime(),
    val errorType: String? = null
)