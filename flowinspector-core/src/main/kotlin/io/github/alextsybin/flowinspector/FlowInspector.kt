package io.github.alextsybin.flowinspector

import io.github.alextsybin.flowinspector.event.EventRecorder
import io.github.alextsybin.flowinspector.event.FlowEvent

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