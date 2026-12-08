package dev.dimension.flare.data.platform

import dev.dimension.flare.data.repository.AccountService
import dev.dimension.flare.model.MicroBlogKey
import kotlinx.coroutines.flow.firstOrNull

/**
 * Reads the stored X web session cookie (`chocolate`: `auth_token` + `ct0`) for one logged-in
 * account. The cookie is what `XQTService` replays against the authenticated web API, so exporting
 * it lets an external worker issue authenticated requests without this app process being online.
 */
public suspend fun AccountService.xqtSessionCookie(accountKey: MicroBlogKey): String? =
    credentialFlow(accountKey, XQTCredential.serializer()).firstOrNull()?.chocolate
