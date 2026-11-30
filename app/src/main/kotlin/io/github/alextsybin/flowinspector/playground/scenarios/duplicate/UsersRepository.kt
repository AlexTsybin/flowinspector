package io.github.alextsybin.flowinspector.playground.scenarios.duplicate

import android.util.Log
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

class UsersRepository {

    fun observeUsers(): Flow<List<String>> = flow {

        Log.d("FlowPlayground", "Network request started")

        delay(1500)

        emit(
            listOf(
                "Alice",
                "Bob",
                "Charlie"
            )
        )

        Log.d("FlowPlayground", "Network request finished")
    }
}