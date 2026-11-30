package io.github.alextsybin.flowinspector.playground

import io.github.alextsybin.flowinspector.EventStore
import io.github.alextsybin.flowinspector.FlowRegistry

object PlaygroundInspector {

    val eventStore = EventStore(capacity = 2048)

    val flowRegistry = FlowRegistry()
}