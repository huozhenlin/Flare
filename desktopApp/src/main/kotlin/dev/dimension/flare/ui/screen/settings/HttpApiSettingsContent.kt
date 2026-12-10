package dev.dimension.flare.ui.screen.settings

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.text.input.TextFieldLineLimits
import androidx.compose.foundation.text.input.rememberTextFieldState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import dev.dimension.flare.httpapi.FlareHttpServer
import io.github.composefluent.FluentTheme
import io.github.composefluent.component.Button
import io.github.composefluent.component.Switcher
import io.github.composefluent.component.Text
import io.github.composefluent.component.TextField
import kotlinx.coroutines.delay

@Composable
internal fun HttpApiSettingsContent() {
    var authenticationEnabled by remember { mutableStateOf(FlareHttpServer.isAuthenticationEnabled()) }
    var heartbeatEnabled by remember { mutableStateOf(FlareHttpServer.isHeartbeatEnabled()) }
    var heartbeatSummary by remember { mutableStateOf(FlareHttpServer.lastHeartbeatSummary()) }
    val token = remember { FlareHttpServer.bearerToken() }
    val portState = rememberTextFieldState(FlareHttpServer.configuredPort().toString())
    val hubUrlState = rememberTextFieldState(FlareHttpServer.hubUrl())
    val nodeIdState = rememberTextFieldState(FlareHttpServer.nodeId())
    val hubTokenState = rememberTextFieldState(FlareHttpServer.hubToken())
    val intervalState = rememberTextFieldState(FlareHttpServer.heartbeatIntervalSec().toString())

    LaunchedEffect(Unit) {
        while (true) {
            heartbeatSummary = FlareHttpServer.lastHeartbeatSummary()
            delay(2_000L)
        }
    }

    Column(Modifier.fillMaxWidth().padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
        Text("API server: listening on 0.0.0.0:${FlareHttpServer.configuredPort()}")
        Text("Bearer token", style = FluentTheme.typography.caption)
        Text(token, style = FluentTheme.typography.caption)
        TextField(
            rememberTextFieldState(token),
            Modifier.fillMaxWidth(),
            enabled = false,
            header = { Text("Authorization: Bearer <token>") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        Switcher(
            checked = authenticationEnabled,
            onCheckStateChange = {
                FlareHttpServer.setAuthenticationEnabled(it)
                authenticationEnabled = it
            },
            textBefore = true,
        )
        Text("Require Authorization header (credential export always requires it)", style = FluentTheme.typography.caption)
        TextField(
            portState,
            Modifier.fillMaxWidth(),
            header = { Text("API port (1024 - 65535, applying restarts the server)") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        Button(
            onClick = {
                portState.text
                    .toString()
                    .toIntOrNull()
                    ?.let(FlareHttpServer::setPort)
            },
        ) {
            Text("Apply port")
        }

        Text("SpiderHub Heartbeat & Cookie/Fingerprint Sync", style = FluentTheme.typography.bodyStrong)
        Text("Last heartbeat: $heartbeatSummary", style = FluentTheme.typography.caption)
        Switcher(
            checked = heartbeatEnabled,
            onCheckStateChange = {
                FlareHttpServer.updateHubConfig(heartbeatEnabled = it)
                heartbeatEnabled = it
                if (it) FlareHttpServer.triggerHeartbeatAsync("toggle_enabled")
            },
            textBefore = true,
        )
        Text("Automatically report heartbeat, cookies, proxies, and client fingerprint to SpiderHub", style = FluentTheme.typography.caption)
        TextField(
            hubUrlState,
            Modifier.fillMaxWidth(),
            header = { Text("SpiderHub URL (e.g. http://11.9.5.202:8830)") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        TextField(
            nodeIdState,
            Modifier.fillMaxWidth(),
            header = { Text("Node ID (unique identifier for this Windows VM)") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        TextField(
            hubTokenState,
            Modifier.fillMaxWidth(),
            header = { Text("Hub Secret Token (optional)") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        TextField(
            intervalState,
            Modifier.fillMaxWidth(),
            header = { Text("Heartbeat interval in seconds (5 - 3600)") },
            lineLimits = TextFieldLineLimits.SingleLine,
        )
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            Button(
                onClick = {
                    FlareHttpServer.updateHubConfig(
                        hubUrl = hubUrlState.text.toString(),
                        nodeId = nodeIdState.text.toString(),
                        hubToken = hubTokenState.text.toString(),
                        heartbeatEnabled = heartbeatEnabled,
                        heartbeatIntervalSec = intervalState.text.toString().toIntOrNull() ?: 30,
                    )
                    FlareHttpServer.triggerHeartbeatAsync("settings_save")
                },
            ) {
                Text("Save Hub Config & Sync")
            }
            Button(
                onClick = {
                    FlareHttpServer.triggerHeartbeatAsync("manual_button")
                },
            ) {
                Text("Send Heartbeat Now")
            }
        }
    }
}
