package io.github.alextsybin.flowinspector.playground

import io.github.alextsybin.flowinspector.storage.EventStore
import io.github.alextsybin.flowinspector.registry.FlowRegistry

object PlaygroundInspector {

    val eventStore = EventStore(capacity = 2048)

    val flowRegistry = FlowRegistry()
}