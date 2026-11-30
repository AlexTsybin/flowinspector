package io.github.alextsybin.flowinspector.playground

import android.util.Log
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Button
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import io.github.alextsybin.flowinspector.inspect
import kotlinx.coroutines.launch

@Composable
fun DuplicateCollectionsScreen(
    modifier: Modifier = Modifier
) {

    val repository = remember { UsersRepository() }

    val usersFlow = remember(repository) {
        repository
            .observeUsers()
            .inspect("UsersRepository.users")
    }

    val scope = rememberCoroutineScope()

    Column(
        modifier = modifier.padding(24.dp),
        verticalArrangement = Arrangement.spacedBy(16.dp)
    ) {
        Text(
            text = "Duplicate Collections",
            style = MaterialTheme.typography.headlineSmall
        )

        Button(
            onClick = {
                scope.launch {
                    usersFlow.collect { users ->
                        Log.d(
                            "FlowPlayground",
                            "Collector #1: $users"
                        )
                    }
                }

                scope.launch {
                    usersFlow.collect { users ->
                        Log.d(
                            "FlowPlayground",
                            "Collector #2: $users"
                        )
                    }
                }
            }
        ) {
            Text("Start two collectors")
        }
        Button(
            onClick = {
                val snapshot =
                    PlaygroundInspector.eventStore.snapshot()

                Log.d(
                    "FlowPlayground",
                    """
                    EventStore snapshot:
                    Stored: ${snapshot.events.size}
                    Recorded: ${snapshot.totalRecorded}
                    Evicted: ${snapshot.evictedCount}
                    """.trimIndent()
                )

                snapshot.events.forEach {
                    Log.d("FlowPlayground", it.toString())
                }
            }
        ) {
            Text("Show EventStore snapshot")
        }
        Button(
            onClick = {
                PlaygroundInspector.flowRegistry
                    .snapshot()
                    .forEach { stats ->
                        Log.d("FlowPlayground", stats.toString())
                    }
            }
        ) {
            Text("Show Flow Statistics")
        }
    }
}