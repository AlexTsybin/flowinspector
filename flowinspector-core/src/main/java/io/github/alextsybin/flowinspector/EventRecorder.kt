package io.github.alextsybin.flowinspector

internal class EventRecorder(
    private val onEvent: (FlowEvent) -> Unit,
) {

    fun record(event: FlowEvent) {
        try {
            onEvent(event)
        } catch (_: Exception) {
            // Inspector failures must not affect
            // the observed flow.
        }
    }
}