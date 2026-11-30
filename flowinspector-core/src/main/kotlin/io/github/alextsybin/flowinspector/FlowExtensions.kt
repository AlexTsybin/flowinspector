package io.github.alextsybin.flowinspector

import io.github.alextsybin.flowinspector.event.EventRecorder
import io.github.alextsybin.flowinspector.event.FlowEvent
import io.github.alextsybin.flowinspector.event.FlowEventType
import kotlinx.coroutines.CancellationException
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

private val flowIds = AtomicLong(0)
private val collectionIds = AtomicLong(0)

fun <T> Flow<T>.inspect(
    name: String,
): Flow<T> = inspectInternal(
    name = name,
    recorderProvider = FlowInspector::currentRecorder
)

fun <T> Flow<T>.inspect(
    name: String,
    onEvent: (FlowEvent) -> Unit
): Flow<T> {

    val recorder = EventRecorder(onEvent)

    return inspectInternal(
        name = name,
        recorderProvider = { recorder }
    )
}

private fun <T> Flow<T>.inspectInternal(
    name: String,
    recorderProvider: () -> EventRecorder?
): Flow<T> {

    val flowId = flowIds.incrementAndGet()

    return flow {

        val collectionId = collectionIds.incrementAndGet()
        val recorder = recorderProvider()

        fun record(
            type: FlowEventType,
            cause: Throwable? = null
        ) {
            recorder?.record(
                FlowEvent(
                    flowId = flowId,
                    collectionId = collectionId,
                    name = name,
                    type = type,
                    errorType = cause?.javaClass?.name
                )
            )
        }

        record(FlowEventType.STARTED)

        try {
            this@inspectInternal.collect { value ->

                record(FlowEventType.EMISSION)

                emit(value)
            }
        } catch (e: CancellationException) {

            record(FlowEventType.CANCELLED, e)
            throw e

        } catch (e: Throwable) {

            record(FlowEventType.FAILED, e)
            throw e
        }

        record(FlowEventType.COMPLETED)
    }
}
