package io.github.alextsybin.flowinspector

object FlowInspector {

    @Volatile
    private var recorder: EventRecorder? = null

    fun setEventSink(
        onEvent: (FlowEvent) -> Unit
    ) {
        recorder = EventRecorder(onEvent)
    }

    fun clearEventSink() {
        recorder = null
    }

    internal fun currentRecorder(): EventRecorder? {
        return recorder
    }
}