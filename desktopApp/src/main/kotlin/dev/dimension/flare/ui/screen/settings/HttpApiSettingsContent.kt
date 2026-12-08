package dev.dimension.flare.ui.screen.settings

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.text.input.TextFieldLineLimits
import androidx.compose.foundation.text.input.rememberTextFieldState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import dev.dimension.flare.httpapi.FlareHttpServer
import io.github.composefluent.FluentTheme
import io.github.composefluent.component.Button
import io.github.composefluent.component.Text
import io.github.composefluent.component.TextField
import io.github.composefluent.component.Switcher

@Composable
internal fun HttpApiSettingsContent() {
    var authenticationEnabled by remember { mutableStateOf(FlareHttpServer.isAuthenticationEnabled()) }
    val token = remember { FlareHttpServer.bearerToken() }
    val portState = rememberTextFieldState(FlareHttpServer.configuredPort().toString())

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
    }
}
