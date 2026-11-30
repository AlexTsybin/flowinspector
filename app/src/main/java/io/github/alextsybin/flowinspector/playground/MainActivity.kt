package io.github.alextsybin.flowinspector.playground

import android.os.Bundle
import android.util.Log
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.tooling.preview.Preview
import io.github.alextsybin.flowinspector.FlowInspector
import io.github.alextsybin.flowinspector.playground.ui.theme.FlowInspectorTheme

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()

        FlowInspector.setEventSink { event ->

            PlaygroundInspector.flowRegistry.record(event)

            PlaygroundInspector.eventStore.record(event)

            Log.d("FlowPlayground", event.toString())
        }

        setContent {
            FlowInspectorTheme {
                Scaffold(modifier = Modifier.fillMaxSize()) { innerPadding ->
                    DuplicateCollectionsScreen(
                        modifier = Modifier.padding(innerPadding)
                    )
                }
            }
        }
    }
}