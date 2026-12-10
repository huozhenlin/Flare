package dev.dimension.flare.httpapi

import dev.dimension.flare.common.Locale
import dev.dimension.flare.data.datasource.microblog.ActionMenu
import dev.dimension.flare.data.datasource.microblog.PostActionFamily
import dev.dimension.flare.data.datasource.microblog.accountProfileFlow
import dev.dimension.flare.data.datasource.microblog.capabilities
import dev.dimension.flare.data.datasource.microblog.paging.PagingRequest
import dev.dimension.flare.data.model.ProxyMode
import dev.dimension.flare.data.model.ProxyPolicy
import dev.dimension.flare.data.model.ProxyProfile
import dev.dimension.flare.data.model.ProxyProtocol
import dev.dimension.flare.data.model.ProxySettings
import dev.dimension.flare.data.platform.xqtSessionCookie
import dev.dimension.flare.data.platform.xqtStatusReplies
import dev.dimension.flare.data.repository.AccountMicroblogDataSource
import dev.dimension.flare.data.repository.AccountService
import dev.dimension.flare.data.repository.ProxyRepository
import dev.dimension.flare.di.koinGet
import dev.dimension.flare.model.MicroBlogKey
import dev.dimension.flare.ui.model.UiMedia
import dev.dimension.flare.ui.model.UiProfile
import dev.dimension.flare.ui.model.UiState
import dev.dimension.flare.ui.model.UiTimelineV2
import dev.dimension.flare.ui.model.takeSuccess
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest as JavaHttpRequest
import java.net.http.HttpResponse as JavaHttpResponse
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import java.util.prefs.Preferences
import kotlin.system.exitProcess

/** Desktop JVM port of the debug-only private-LAN HTTP API backed by Flare's authenticated social data sources. */
internal object FlareHttpServer {
    private const val TAG = "FlareHttpServer"
    private const val TOKEN_KEY = "bearer_token"
    private const val AUTHENTICATION_ENABLED_KEY = "authentication_enabled"
    private const val PORT_KEY = "port"
    private const val HUB_URL_KEY = "hub_url"
    private const val NODE_ID_KEY = "node_id"
    private const val HUB_TOKEN_KEY = "hub_token"
    private const val HEARTBEAT_ENABLED_KEY = "heartbeat_enabled"
    private const val HEARTBEAT_INTERVAL_SEC_KEY = "heartbeat_interval_sec"
    private const val DEFAULT_PORT = 8890
    private const val DEFAULT_HUB_URL = "http://11.9.5.202:8830"
    private const val DEFAULT_HEARTBEAT_INTERVAL_SEC = 30
    private const val SOCKET_TIMEOUT_MS = 30_000
    private const val MAX_HEADER_LINE_BYTES = 8 * 1024
    private const val MAX_HEADER_COUNT = 64
    private const val MAX_REQUEST_BODY_BYTES = 16 * 1024
    private const val MAX_LIMIT = 100
    private const val API_VERSION = 1
    private const val X_PLATFORM_ID = "xQt"
    private const val X_PUBLIC_BEARER_TOKEN =
        "AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs%3D1Zv7ttfk8LF81IUq16cHjhLTvJu4FA33AGWWjCpTnA"
    private const val X_DEFAULT_USER_AGENT =
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/112.0.0.0 Safari/537.36"
    private const val X_DEFAULT_SEC_CH_UA =
        "\"Chromium\";v=\"116\", \"Not)A;Brand\";v=\"24\", \"Google Chrome\";v=\"116\""
    private const val X_PAIR_DICT_URL =
        "https://raw.githubusercontent.com/fa0311/x-client-transaction-id-pair-dict/refs/heads/main/pair.json"
    private val json = Json { ignoreUnknownKeys = true }
    private val logger = Logger.getLogger(TAG)
    private val preferences: Preferences = Preferences.userNodeForPackage(FlareHttpServer::class.java)
    private val lock = Any()
    private val heartbeatWakeLock = Object()

    @Volatile private var token: String? = null

    @Volatile private var authenticationEnabled: Boolean = true

    @Volatile private var activePort: Int = DEFAULT_PORT

    @Volatile private var serverSocket: ServerSocket? = null

    @Volatile private var executor: ThreadPoolExecutor? = null

    @Volatile private var lastHeartbeatAtMs: Long = 0L

    @Volatile private var lastHeartbeatHttpStatus: Int = 0

    @Volatile private var lastHeartbeatMessage: String = "Waiting for initial heartbeat"

    private var generation: Int = 0

    fun start() {
        val runGeneration: Int
        val port: Int
        synchronized(lock) {
            if (serverSocket != null || executor != null) return
            token = getOrCreateToken()
            authenticationEnabled = isAuthenticationEnabled()
            port = configuredPort()
            activePort = port
            executor = createExecutor()
            runGeneration = ++generation
        }
        Thread({ acceptConnections(runGeneration, port) }, "Flare-HttpApi-Accept").apply {
            isDaemon = true
            start()
        }
        Thread({ heartbeatLoop(runGeneration) }, "Flare-HttpApi-Heartbeat").apply {
            isDaemon = true
            start()
        }
    }

    fun restart() {
        stop()
        start()
    }

    fun stop() {
        val socket: ServerSocket?
        val workers: ThreadPoolExecutor?
        synchronized(lock) {
            generation += 1
            socket = serverSocket
            workers = executor
            serverSocket = null
            executor = null
        }
        wakeHeartbeat()
        runCatching { socket?.close() }
        workers?.shutdownNow()
    }

    fun bearerToken(): String = getOrCreateToken().also { token = it }

    fun isAuthenticationEnabled(): Boolean = preferences.getBoolean(AUTHENTICATION_ENABLED_KEY, true)

    fun setAuthenticationEnabled(enabled: Boolean) {
        preferences.putBoolean(AUTHENTICATION_ENABLED_KEY, enabled)
        authenticationEnabled = enabled
    }

    fun configuredPort(): Int = preferences.getInt(PORT_KEY, DEFAULT_PORT).takeIf(::isValidPort) ?: DEFAULT_PORT

    fun setPort(port: Int) {
        require(isValidPort(port)) { "port must be between 1024 and 65535" }
        preferences.putInt(PORT_KEY, port)
        if (port != activePort) restart()
    }

    fun hubUrl(): String =
        preferences
            .get(
                HUB_URL_KEY,
                System.getenv("FLARE_HUB_URL")?.trim()?.takeIf(String::isNotEmpty) ?: DEFAULT_HUB_URL,
            ).trim()

    fun nodeId(): String =
        preferences
            .get(
                NODE_ID_KEY,
                System.getenv("FLARE_NODE_ID")?.trim()?.takeIf(String::isNotEmpty) ?: defaultNodeId(),
            ).trim()
            .ifEmpty { defaultNodeId() }

    fun hubToken(): String =
        preferences
            .get(
                HUB_TOKEN_KEY,
                System.getenv("FLARE_HUB_TOKEN")?.trim().orEmpty(),
            ).trim()

    fun isHeartbeatEnabled(): Boolean = preferences.getBoolean(HEARTBEAT_ENABLED_KEY, true)

    fun heartbeatIntervalSec(): Int =
        preferences
            .getInt(HEARTBEAT_INTERVAL_SEC_KEY, DEFAULT_HEARTBEAT_INTERVAL_SEC)
            .coerceIn(5, 3600)

    fun lastHeartbeatSummary(): String =
        if (lastHeartbeatAtMs == 0L) {
            lastHeartbeatMessage
        } else {
            "${Instant.ofEpochMilli(lastHeartbeatAtMs)} · HTTP $lastHeartbeatHttpStatus · $lastHeartbeatMessage"
        }

    fun updateHubConfig(
        hubUrl: String? = null,
        nodeId: String? = null,
        hubToken: String? = null,
        heartbeatEnabled: Boolean? = null,
        heartbeatIntervalSec: Int? = null,
    ) {
        hubUrl?.trim()?.let { preferences.put(HUB_URL_KEY, it) }
        nodeId?.trim()?.let { preferences.put(NODE_ID_KEY, it.ifEmpty { defaultNodeId() }) }
        hubToken?.trim()?.let { preferences.put(HUB_TOKEN_KEY, it) }
        heartbeatEnabled?.let { preferences.putBoolean(HEARTBEAT_ENABLED_KEY, it) }
        heartbeatIntervalSec?.let { preferences.putInt(HEARTBEAT_INTERVAL_SEC_KEY, it.coerceIn(5, 3600)) }
        wakeHeartbeat()
    }

    fun triggerHeartbeatAsync(trigger: String = "manual") {
        Thread(
            {
                runCatching { sendHeartbeatOnce(trigger = trigger) }
            },
            "Flare-HttpApi-HeartbeatNow",
        ).apply {
            isDaemon = true
            start()
        }
    }

    private fun isValidPort(port: Int): Boolean = port in 1024..65535

    private fun createExecutor() =
        ThreadPoolExecutor(
            2,
            4,
            30,
            TimeUnit.SECONDS,
            ArrayBlockingQueue(16),
        ) { runnable ->
            Thread(runnable, "Flare-HttpApi-Worker").apply { isDaemon = true }
        }

    private fun acceptConnections(
        runGeneration: Int,
        port: Int,
    ) {
        try {
            ServerSocket().use { socket ->
                socket.reuseAddress = true
                socket.bind(InetSocketAddress(port))
                synchronized(lock) {
                    if (executor == null || generation != runGeneration) return
                    serverSocket = socket
                }
                val authDescription =
                    if (authenticationEnabled) "bearer token=${token.orEmpty()}" else "authentication disabled"
                logger.info("HTTP API listening on 0.0.0.0:$port; $authDescription")
                while (!socket.isClosed) {
                    val client = socket.accept()
                    val workers = executor
                    if (workers == null) {
                        client.close()
                        break
                    }
                    try {
                        workers.execute { handleConnection(client) }
                    } catch (_: RejectedExecutionException) {
                        client.close()
                    }
                }
            }
        } catch (error: Exception) {
            val currentRun = synchronized(lock) { generation == runGeneration && executor != null }
            if (currentRun) logger.severe("HTTP API stopped unexpectedly: ${error.message}")
        } finally {
            synchronized(lock) {
                if (generation == runGeneration) {
                    serverSocket = null
                    executor?.shutdownNow()
                    executor = null
                }
            }
        }
    }

    private fun handleConnection(socket: Socket) {
        socket.use { client ->
            client.soTimeout = SOCKET_TIMEOUT_MS
            BufferedOutputStream(client.getOutputStream()).use { output ->
                try {
                    if (!isPrivateClient(client.inetAddress)) {
                        writeError(output, 403, "Private-network clients only")
                        return
                    }
                    BufferedInputStream(client.getInputStream()).use { input ->
                        val request = HttpRequest.read(input)
                        when {
                            request.method == "OPTIONS" -> {
                                writeJson(output, 204, JsonObject(emptyMap()))
                            }

                            request.method == "GET" && request.path == "/health" -> {
                                writeJson(
                                    output,
                                    200,
                                    buildJsonObject {
                                        put("status", "ok")
                                        put("api_version", API_VERSION)
                                        put("port", activePort)
                                        put("authentication_required", authenticationEnabled)
                                    },
                                )
                            }

                            !isAuthorized(request.headers["authorization"]) -> {
                                writeError(output, 401, "A valid bearer token is required")
                            }

                            request.method == "GET" && request.path == "/v1/accounts" -> {
                                writeJson(output, 200, accountsResponse())
                            }

                            request.method == "GET" && request.path == "/v1/accounts/credential" -> {
                                if (!authenticationEnabled) {
                                    writeError(output, 403, "Credential export requires bearer authentication")
                                } else {
                                    writeJson(output, 200, credentialsResponse())
                                }
                            }

                            request.method == "POST" && request.path == "/v1/search/posts" -> {
                                writeJson(output, 200, searchPosts(request.body))
                            }

                            request.method == "POST" && request.path == "/v1/search/users" -> {
                                writeJson(output, 200, searchUsers(request.body))
                            }

                            request.method == "GET" && request.path == "/v1/app/version" -> {
                                writeJson(output, 200, appVersionResponse())
                            }

                            request.method == "POST" && request.path == "/v1/update/apply" -> {
                                if (!authenticationEnabled) {
                                    writeError(output, 403, "Update requires bearer authentication")
                                } else {
                                    writeJson(output, 200, applyUpdateResponse(request.body))
                                }
                            }

                            request.method == "POST" && request.path == "/v1/status/replies" -> {
                                writeJson(output, 200, statusRepliesResponse(request.body))
                            }

                            request.method == "GET" && request.path == "/v1/hub/status" -> {
                                if (!authenticationEnabled) {
                                    writeError(output, 403, "Hub status requires bearer authentication")
                                } else {
                                    writeJson(output, 200, hubStatusResponse())
                                }
                            }

                            request.method == "POST" && request.path == "/v1/hub/config" -> {
                                if (!authenticationEnabled) {
                                    writeError(output, 403, "Hub config requires bearer authentication")
                                } else {
                                    writeJson(output, 200, updateHubConfigResponse(request.body))
                                }
                            }

                            request.method == "POST" && request.path == "/v1/hub/heartbeat" -> {
                                if (!authenticationEnabled) {
                                    writeError(output, 403, "Hub heartbeat requires bearer authentication")
                                } else {
                                    writeJson(output, 200, triggerHeartbeatResponse(request.body))
                                }
                            }

                            else -> {
                                writeError(output, 404, "Unknown endpoint")
                            }
                        }
                    }
                } catch (error: ApiException) {
                    writeError(output, error.status, error.message ?: "Request failed")
                } catch (error: Exception) {
                    logger.warning("HTTP request failed: ${error.message}")
                    writeError(output, 500, error.message ?: error.javaClass.simpleName)
                }
            }
        }
    }

    private fun accountsResponse(): JsonObject =
        runBlocking {
            val accounts = koinGet<AccountService>().allAccountServicesFlow().first().filter { it.platformId == X_PLATFORM_ID }
            buildJsonObject {
                put("api_version", API_VERSION)
                put(
                    "accounts",
                    buildJsonArray {
                        accounts.forEach { account ->
                            add(
                                buildJsonObject {
                                    put("id", account.accountKey.id)
                                    put("host", account.accountKey.host)
                                    put("platform", account.platformId)
                                },
                            )
                        }
                    },
                )
            }
        }

    /** Exports the stored X web session cookie of every logged-in X account. */
    private fun credentialsResponse(): JsonObject =
        runBlocking {
            val accountService = koinGet<AccountService>()
            val proxySettings = runCatching { koinGet<ProxyRepository>().settings.first() }.getOrElse { ProxySettings() }
            val accounts = accountService.allAccountServicesFlow().first().filter { it.platformId == X_PLATFORM_ID }
            buildJsonObject {
                put("api_version", API_VERSION)
                put("node_id", nodeId())
                put("app_version", appVersionJson())
                put("client_fingerprint", clientFingerprintJson())
                put("global_proxy", globalProxyJson(proxySettings))
                put(
                    "credentials",
                    buildJsonArray {
                        accounts.forEach { account ->
                            val chocolate = accountService.xqtSessionCookie(account.accountKey)
                            val profile = cachedAccountProfile(account)
                            add(credentialJson(account.accountKey, chocolate, profile, proxySettings))
                        }
                    },
                )
            }
        }

    private fun credentialJson(
        accountKey: MicroBlogKey,
        chocolate: String?,
        profile: UiProfile? = null,
        proxySettings: ProxySettings? = null,
    ): JsonObject =
        buildJsonObject {
            put("account_id", accountKey.id)
            put("host", accountKey.host)
            put("platform", X_PLATFORM_ID)
            putNullable("handle", profile?.handle?.raw)
            putNullable("name", profile?.name?.innerText)
            putNullable("avatar_url", profile?.avatar?.url)
            putNullable("session_cookie", chocolate)
            putNullable("auth_token", chocolate?.let { cookieValue(it, "auth_token") })
            putNullable("ct0", chocolate?.let { cookieValue(it, "ct0") })
            putNullable("guest_token", chocolate?.let { cookieValue(it, "gt") })
            putNullable("twid", chocolate?.let { cookieValue(it, "twid") })
            putNullable("kdt", chocolate?.let { cookieValue(it, "kdt") })
            put(
                "cookie_names",
                buildJsonArray {
                    cookieNames(chocolate).forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) }
                },
            )
            if (proxySettings != null) {
                put("proxy", accountProxyJson(accountKey, proxySettings))
            }
        }

    private fun cookieValue(
        cookie: String,
        name: String,
    ): String? {
        for (part in cookie.split(';')) {
            val pair = part.trim().split('=', limit = 2)
            if (pair.size == 2 && pair[0].equals(name, ignoreCase = true)) {
                pair[1].takeIf(String::isNotEmpty)?.let { return it }
            }
        }
        return null
    }

    private fun cookieNames(cookie: String?): List<String> {
        if (cookie.isNullOrBlank()) return emptyList()
        return cookie
            .split(';')
            .mapNotNull { part ->
                val name = part.trim().substringBefore('=', "").trim()
                name.takeIf(String::isNotEmpty)
            }.distinct()
    }

    private suspend fun cachedAccountProfile(account: AccountMicroblogDataSource): UiProfile? =
        runCatching {
            withTimeoutOrNull(800L) {
                account.dataSource
                    .accountProfileFlow()
                    ?.firstOrNull { it is UiState.Success }
                    ?.takeSuccess()
            }
        }.getOrNull()

    private fun clientFingerprintJson(): JsonObject =
        buildJsonObject {
            put("user_agent", X_DEFAULT_USER_AGENT)
            put("sec_ch_ua", X_DEFAULT_SEC_CH_UA)
            put("sec_ch_ua_mobile", "?0")
            put("sec_ch_ua_platform", "\"Windows\"")
            put("sec_fetch_dest", "empty")
            put("sec_fetch_mode", "cors")
            put("sec_fetch_site", "same-origin")
            put("client_language", normalizedClientLanguage(Locale.language))
            put("bearer_token", X_PUBLIC_BEARER_TOKEN)
            put("x_twitter_active_user", "yes")
            put("x_twitter_auth_type", "OAuth2Session")
            put(
                "transaction_id_spec",
                buildJsonObject {
                    put("keyword", "obfiowerehiring")
                    put("addition_random_number", 3)
                    put("epoch_offset_sec", 1682924400L)
                    put("pair_dict_url", X_PAIR_DICT_URL)
                },
            )
            put(
                "graphql_query_ids",
                buildJsonObject {
                    put("SearchTimeline", "Yw6L66Pw54NHKuq4Dp7b4Q")
                    put("TweetDetail", "oCon7R-cgWRFy6EfZjaKfg")
                    put("Bookmarks", "XD0ViOeSOW4YoeNTGjVaYw")
                    put("UserTweets", "36rb3Xj3iJ64Q-9wKDjCcQ")
                    put("UserTweetsAndReplies", "D5eKzDa5ZoJuC1TCeAXbWA")
                },
            )
        }

    private fun normalizedClientLanguage(locale: String): String {
        val normalized = locale.trim().replace('_', '-')
        if (normalized.isBlank()) return "en"
        if (normalized.equals("en-GB", ignoreCase = true)) return "en-GB"
        val lower = normalized.lowercase()
        return when {
            lower == "zh" || lower.startsWith("zh-hans") || lower == "zh-cn" -> "zh-cn"
            lower.startsWith("zh-hant") || lower == "zh-tw" || lower == "zh-hk" -> "zh-tw"
            else -> lower.substringBefore('-').ifBlank { "en" }
        }
    }

    private fun globalProxyJson(settings: ProxySettings): JsonObject {
        val policy = settings.global
        val profile =
            if (policy.mode == ProxyMode.PROXY) {
                settings.profiles.firstOrNull { it.id == policy.proxyId }
            } else {
                null
            }
        return proxyPolicyJson(
            policyMode = policy.mode,
            effectiveMode = policy.mode,
            profile = profile,
        )
    }

    private fun accountProxyJson(
        accountKey: MicroBlogKey,
        settings: ProxySettings,
    ): JsonObject {
        val explicitPolicy: ProxyPolicy = settings.policy(accountKey)
        val resolvedPolicy: ProxyPolicy =
            if (explicitPolicy.mode == ProxyMode.INHERIT) {
                settings.global
            } else {
                explicitPolicy
            }
        val profile: ProxyProfile? =
            if (resolvedPolicy.mode == ProxyMode.PROXY) {
                settings.profiles.firstOrNull { it.id == resolvedPolicy.proxyId }
            } else {
                null
            }
        return proxyPolicyJson(
            policyMode = explicitPolicy.mode,
            effectiveMode = resolvedPolicy.mode,
            profile = profile,
        )
    }

    private fun proxyPolicyJson(
        policyMode: ProxyMode,
        effectiveMode: ProxyMode,
        profile: ProxyProfile?,
    ): JsonObject {
        val protocolName = profile?.protocol?.name
        val host = profile?.host
        val port = profile?.port
        val proxyUrl =
            if (effectiveMode == ProxyMode.PROXY && protocolName != null && !host.isNullOrBlank() && port != null) {
                val scheme =
                    when (profile.protocol) {
                        ProxyProtocol.HTTP -> "http"
                        ProxyProtocol.HTTPS -> "https"
                        ProxyProtocol.SOCKS5 -> "socks5"
                    }
                "$scheme://$host:$port"
            } else {
                null
            }
        return buildJsonObject {
            put("policy_mode", policyMode.name)
            put("effective_mode", effectiveMode.name)
            putNullable("profile_id", profile?.id)
            putNullable("profile_name", profile?.name)
            putNullable("protocol", protocolName)
            putNullable("host", host)
            put("port", port?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: JsonNull)
            putNullable("proxy_url", proxyUrl)
        }
    }

    private fun heartbeatLoop(runGeneration: Int) {
        sleepInterruptibly(5_000L)
        while (true) {
            val active = synchronized(lock) { generation == runGeneration && executor != null }
            if (!active) return
            if (isHeartbeatEnabled() && hubUrl().isNotBlank()) {
                runCatching { sendHeartbeatOnce(trigger = "scheduled") }
                    .onFailure { error ->
                        lastHeartbeatAtMs = System.currentTimeMillis()
                        lastHeartbeatHttpStatus = 0
                        lastHeartbeatMessage = "Error: ${error.message ?: error.javaClass.simpleName}"
                        logger.warning("Heartbeat to hub failed: ${error.message}")
                    }
            }
            val waitMs = heartbeatIntervalSec() * 1_000L
            sleepInterruptibly(waitMs)
        }
    }

    private fun sleepInterruptibly(timeoutMs: Long) {
        synchronized(heartbeatWakeLock) {
            runCatching { heartbeatWakeLock.wait(timeoutMs.coerceAtLeast(250L)) }
        }
    }

    private fun wakeHeartbeat() {
        synchronized(heartbeatWakeLock) {
            heartbeatWakeLock.notifyAll()
        }
    }

    private fun buildHeartbeatPayload(trigger: String): JsonObject =
        runBlocking {
            val accountService = koinGet<AccountService>()
            val proxySettings = runCatching { koinGet<ProxyRepository>().settings.first() }.getOrElse { ProxySettings() }
            val accounts = accountService.allAccountServicesFlow().first().filter { it.platformId == X_PLATFORM_ID }
            val lanIps = detectLanIpv4Addresses()
            buildJsonObject {
                put("api_version", API_VERSION)
                put("trigger", trigger)
                put("node_id", nodeId())
                put("node_type", "flare_desktop")
                put("hostname", detectHostname())
                putNullable("lan_ip", lanIps.firstOrNull())
                put(
                    "lan_ips",
                    buildJsonArray {
                        lanIps.forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) }
                    },
                )
                put("httpapi_port", activePort)
                put("httpapi_token", bearerToken())
                put("authentication_required", authenticationEnabled)
                put("timestamp_ms", System.currentTimeMillis())
                put("app_version", appVersionJson())
                put("client_fingerprint", clientFingerprintJson())
                put("global_proxy", globalProxyJson(proxySettings))
                put(
                    "accounts",
                    buildJsonArray {
                        accounts.forEach { account ->
                            val chocolate = accountService.xqtSessionCookie(account.accountKey)
                            val profile = cachedAccountProfile(account)
                            add(credentialJson(account.accountKey, chocolate, profile, proxySettings))
                        }
                    },
                )
            }
        }

    private fun sendHeartbeatOnce(
        trigger: String,
        targetHubUrlOverride: String? = null,
    ): JsonObject {
        val baseHubUrl = (targetHubUrlOverride?.trim()?.takeIf(String::isNotEmpty) ?: hubUrl()).trimEnd('/')
        if (!baseHubUrl.startsWith("http://") && !baseHubUrl.startsWith("https://")) {
            throw ApiException(400, "hub_url must start with http:// or https://")
        }
        val endpoint = "$baseHubUrl/internal/v1/nodes/heartbeat"
        val payload = buildHeartbeatPayload(trigger = trigger)
        val payloadBytes = payload.toString().toByteArray(StandardCharsets.UTF_8)
        val client =
            HttpClient
                .newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build()
        val requestBuilder =
            JavaHttpRequest
                .newBuilder(URI.create(endpoint))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json; charset=utf-8")
                .header("Accept", "application/json")
                .header("X-Flare-Node-Id", nodeId())
        val secret = hubToken()
        if (secret.isNotEmpty()) {
            requestBuilder.header("Authorization", "Bearer $secret")
            requestBuilder.header("X-Node-Token", secret)
        }
        val response =
            try {
                client.send(
                    requestBuilder.POST(JavaHttpRequest.BodyPublishers.ofByteArray(payloadBytes)).build(),
                    JavaHttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8),
                )
            } catch (error: Exception) {
                lastHeartbeatAtMs = System.currentTimeMillis()
                lastHeartbeatHttpStatus = 0
                lastHeartbeatMessage = "Failed: ${error.message ?: error.javaClass.simpleName}"
                throw error
            }

        lastHeartbeatAtMs = System.currentTimeMillis()
        lastHeartbeatHttpStatus = response.statusCode()
        val responseBody = response.body().orEmpty()
        val parsedResponse =
            runCatching { json.parseToJsonElement(responseBody).jsonObject }.getOrNull()
        lastHeartbeatMessage =
            if (response.statusCode() in 200..299) {
                "OK (${payload["accounts"]?.let { (it as? kotlinx.serialization.json.JsonArray)?.size } ?: 0} accounts synced)"
            } else {
                "HTTP ${response.statusCode()}: ${responseBody.take(120)}"
            }

        parsedResponse?.get("pending_command")?.takeUnless { it is JsonNull }?.jsonObject?.let { cmd ->
            val action = cmd["action"]?.jsonPrimitive?.contentOrNull
            if (action == "apply_update") {
                val zipUrl = cmd["zip_url"]?.jsonPrimitive?.contentOrNull
                val expectedCode = cmd["expected_version_code"]?.jsonPrimitive?.intOrNull
                if (!zipUrl.isNullOrBlank()) {
                    runCatching {
                        val updateBody =
                            buildJsonObject {
                                put("zip_url", zipUrl)
                                if (expectedCode != null) put("expected_version_code", expectedCode)
                            }.toString().toByteArray(StandardCharsets.UTF_8)
                        applyUpdateResponse(updateBody)
                    }.onFailure { logger.warning("Pending update command failed: ${it.message}") }
                }
            }
        }

        return buildJsonObject {
            put("status", if (response.statusCode() in 200..299) "ok" else "error")
            put("hub_endpoint", endpoint)
            put("http_status", response.statusCode())
            put("last_heartbeat_at_ms", lastHeartbeatAtMs)
            put("message", lastHeartbeatMessage)
            put("hub_response", parsedResponse ?: JsonNull)
        }
    }

    private fun hubStatusResponse(): JsonObject =
        buildJsonObject {
            put("api_version", API_VERSION)
            put(
                "hub_config",
                buildJsonObject {
                    put("hub_url", hubUrl())
                    put("node_id", nodeId())
                    put("hub_token_configured", hubToken().isNotEmpty())
                    put("heartbeat_enabled", isHeartbeatEnabled())
                    put("heartbeat_interval_sec", heartbeatIntervalSec())
                },
            )
            put(
                "heartbeat_state",
                buildJsonObject {
                    put("last_heartbeat_at_ms", lastHeartbeatAtMs)
                    put("last_http_status", lastHeartbeatHttpStatus)
                    put("last_message", lastHeartbeatMessage)
                },
            )
            put("snapshot", buildHeartbeatPayload(trigger = "inspect"))
        }

    private fun updateHubConfigResponse(body: ByteArray): JsonObject {
        if (body.isEmpty()) throw ApiException(400, "JSON request body is required")
        val root =
            try {
                json.parseToJsonElement(body.toString(StandardCharsets.UTF_8)).jsonObject
            } catch (_: Exception) {
                throw ApiException(400, "Malformed JSON request body")
            }
        val newHubUrl = root["hub_url"]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        val newNodeId = root["node_id"]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        val newHubToken = root["hub_token"]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        val newEnabled = root["heartbeat_enabled"]?.takeUnless { it is JsonNull }?.jsonPrimitive?.booleanOrNull
        val newInterval = root["heartbeat_interval_sec"]?.takeUnless { it is JsonNull }?.jsonPrimitive?.intOrNull
        updateHubConfig(
            hubUrl = newHubUrl,
            nodeId = newNodeId,
            hubToken = newHubToken,
            heartbeatEnabled = newEnabled,
            heartbeatIntervalSec = newInterval,
        )
        if (isHeartbeatEnabled() && hubUrl().isNotBlank()) {
            triggerHeartbeatAsync(trigger = "config_updated")
        }
        return hubStatusResponse()
    }

    private fun triggerHeartbeatResponse(body: ByteArray): JsonObject {
        val targetOverride =
            if (body.isEmpty()) {
                null
            } else {
                runCatching {
                    json
                        .parseToJsonElement(body.toString(StandardCharsets.UTF_8))
                        .jsonObject["hub_url"]
                        ?.takeUnless { it is JsonNull }
                        ?.jsonPrimitive
                        ?.contentOrNull
                }.getOrNull()
            }
        return try {
            sendHeartbeatOnce(trigger = "api_trigger", targetHubUrlOverride = targetOverride)
        } catch (error: ApiException) {
            throw error
        } catch (error: Exception) {
            buildJsonObject {
                put("status", "error")
                put("http_status", 0)
                put("last_heartbeat_at_ms", lastHeartbeatAtMs)
                put("message", error.message ?: error.javaClass.simpleName)
            }
        }
    }

    private fun defaultNodeId(): String = "${detectHostname()}:${configuredPort()}"

    private fun detectHostname(): String =
        runCatching {
            System.getenv("COMPUTERNAME")?.takeIf(String::isNotBlank)
                ?: System.getenv("HOSTNAME")?.takeIf(String::isNotBlank)
                ?: InetAddress.getLocalHost().hostName
        }.getOrDefault("flare-node")

    private fun detectLanIpv4Addresses(): List<String> =
        runCatching {
            val result = mutableListOf<String>()
            val interfaces = NetworkInterface.getNetworkInterfaces() ?: return@runCatching emptyList()
            while (interfaces.hasMoreElements()) {
                val networkInterface = interfaces.nextElement()
                if (!networkInterface.isUp || networkInterface.isLoopback) continue
                val addresses = networkInterface.inetAddresses
                while (addresses.hasMoreElements()) {
                    val address = addresses.nextElement()
                    if (address is Inet4Address && !address.isLoopbackAddress && !address.isLinkLocalAddress) {
                        result.add(address.hostAddress)
                    }
                }
            }
            result.distinct()
        }.getOrDefault(emptyList())

    private fun searchPosts(body: ByteArray): JsonObject =
        runBlocking {
            val request = SearchRequest.parse(body)
            val account = selectAccount(request)
            val search = account.dataSource.capabilities.search ?: throw ApiException(409, "Selected account does not support search")
            val page = search.searchStatus(request.query).load(request.limit, request.pagingRequest())
            buildJsonObject {
                put("api_version", API_VERSION)
                put("account_id", account.accountKey.id)
                put("query", request.query)
                put(
                    "items",
                    buildJsonArray {
                        page.data.mapNotNull(::postFromTimelineItem).forEach { add(postJson(it)) }
                    },
                )
                putNullable("next_cursor", page.nextKey)
                put("has_more", page.nextKey != null)
            }
        }

    private fun searchUsers(body: ByteArray): JsonObject =
        runBlocking {
            val request = SearchRequest.parse(body)
            val account = selectAccount(request)
            val search = account.dataSource.capabilities.search ?: throw ApiException(409, "Selected account does not support search")
            val page = search.searchUser(request.query).load(request.limit, request.pagingRequest())
            buildJsonObject {
                put("api_version", API_VERSION)
                put("account_id", account.accountKey.id)
                put("query", request.query)
                put("items", buildJsonArray { page.data.forEach { add(profileJson(it)) } })
                putNullable("next_cursor", page.nextKey)
                put("has_more", page.nextKey != null)
            }
        }

    private suspend fun selectAccount(request: SearchRequest): AccountMicroblogDataSource =
        selectAccount(request.accountId, request.accountHost)

    private suspend fun selectAccount(
        accountId: String?,
        accountHost: String?,
    ): AccountMicroblogDataSource {
        val candidates = koinGet<AccountService>().allAccountServicesFlow().first().filter { it.platformId == X_PLATFORM_ID }
        return candidates.firstOrNull {
            (accountId == null || it.accountKey.id == accountId) &&
                (accountHost == null || it.accountKey.host.equals(accountHost, ignoreCase = true))
        } ?: throw ApiException(404, "No matching logged-in X account")
    }

    private fun appVersionResponse(): JsonObject =
        appVersionJson()

    private fun appVersionJson(): JsonObject =
        buildJsonObject {
            put("api_version", API_VERSION)
            put("version_name", dev.dimension.flare.BuildConfig.versionName)
            put("version_code", dev.dimension.flare.BuildConfig.versionCode)
        }

    /**
     * Self-update: downloads the new Windows zip, spawns a detached PowerShell updater
     * that waits for this process to exit, overwrites the install directory, and restarts
     * the app. The HTTP response returns immediately; the JVM exits shortly after.
     */
    private fun applyUpdateResponse(body: ByteArray): JsonObject {
        val request = UpdateRequest.parse(body)
        val current = dev.dimension.flare.BuildConfig.versionCode
        request.expectedVersionCode?.let { expected ->
            if (expected <= current) throw ApiException(409, "Already up to date (installed=$current, expected=$expected)")
        }
        val command =
            ProcessHandle.current().info().command().orElse(null)
                ?: throw ApiException(409, "Not running from a packaged executable; update requires the Flare.exe layout")
        val exePath =
            runCatching { Path.of(command).toRealPath() }.getOrElse { throw ApiException(409, "Cannot resolve executable path") }
        if (!exePath.fileName.toString().endsWith(".exe", ignoreCase = true)) {
            throw ApiException(409, "Not running from a packaged executable; update requires the Flare.exe layout")
        }
        val installRoot = exePath.parent.parent

        val zipPath = Files.createTempFile("flare-update-", ".zip")
        Thread(
            {
                try {
                    downloadTo(request.zipUrl, zipPath)
                    if (!isZipFile(zipPath)) throw IllegalStateException("Downloaded update is not a zip file")
                    val scriptPath = Files.createTempFile("flare-updater-", ".ps1")
                    val script =
                        buildString {
                            append("\$ErrorActionPreference = 'Stop'\n")
                            append("\$zip = '$zipPath'\n")
                            append("\$root = '$installRoot'\n")
                            append("\$exe = '$exePath'\n")
                            append("Start-Sleep -Seconds 6\n")
                            append("for (\$i = 0; \$i -lt 5; \$i++) {\n")
                            append("  try { Expand-Archive -Path \$zip -DestinationPath \$root -Force; break } catch { Start-Sleep -Seconds 3 }\n")
                            append("}\n")
                            append("Remove-Item \$zip -Force\n")
                            append("Start-Process -FilePath \$exe -WorkingDirectory (Split-Path \$exe)\n")
                            append("Remove-Item \$PSCommandPath -Force\n")
                        }
                    Files.writeString(scriptPath, script, StandardCharsets.UTF_8)
                    logger.info("Update downloaded; launching updater and exiting")
                    Runtime
                        .getRuntime()
                        .exec(
                            arrayOf(
                                "cmd.exe",
                                "/c",
                                "start",
                                "FlareUpdater",
                                "powershell.exe",
                                "-NoProfile",
                                "-ExecutionPolicy",
                                "Bypass",
                                "-WindowStyle",
                                "Hidden",
                                "-File",
                                scriptPath.toString(),
                            ),
                        )
                    stop()
                    exitProcess(0)
                } catch (error: Exception) {
                    logger.severe("Self-update failed: ${error.message}")
                    runCatching { Files.deleteIfExists(zipPath) }
                }
            },
            "Flare-Update",
        ).apply { isDaemon = false }.start()
        return buildJsonObject {
            put("status", "started")
            put("current_version_code", current)
            put("message", "Downloading update; the app will restart automatically")
        }
    }

    private fun downloadTo(
        url: String,
        target: Path,
    ) {
        val client =
            java.net.http.HttpClient
                .newHttpClient()
        val httpRequest =
            java.net.http.HttpRequest
                .newBuilder(java.net.URI.create(url))
                .header("Accept", "application/octet-stream")
                .GET()
                .build()
        val response = client.send(httpRequest, java.net.http.HttpResponse.BodyHandlers.ofFile(target))
        if (response.statusCode() !in 200..299) {
            throw IllegalStateException("Update download failed with HTTP ${response.statusCode()}")
        }
    }

    private fun isZipFile(path: Path): Boolean {
        val header = ByteArray(2)
        Files.newInputStream(path).use { input ->
            if (input.readNBytes(header, 0, 2) < 2) return false
        }
        return header[0] == 'P'.code.toByte() && header[1] == 'K'.code.toByte()
    }

    /** Loads replies of one status via the same TweetDetail call the status detail screen uses. */
    private fun statusRepliesResponse(body: ByteArray): JsonObject =
        runBlocking {
            val request = StatusRepliesRequest.parse(body)
            val account = selectAccount(request.accountId, request.accountHost)
            val chocolate =
                koinGet<AccountService>().xqtSessionCookie(account.accountKey)
                    ?: throw ApiException(409, "Selected account has no stored session cookie")
            val page =
                xqtStatusReplies(
                    accountKey = account.accountKey,
                    chocolate = chocolate,
                    statusId = request.statusId,
                    cursor = request.cursor,
                    pageSize = request.limit,
                )
            buildJsonObject {
                put("api_version", API_VERSION)
                put("status_id", request.statusId)
                put("account_id", account.accountKey.id)
                put(
                    "replies",
                    buildJsonArray {
                        page.items
                            .asSequence()
                            .mapNotNull(::postFromTimelineItem)
                            .filter { it.statusKey.id != request.statusId }
                            .forEach { add(postJson(it)) }
                    },
                )
                putNullable("next_cursor", page.nextCursor)
                put("has_more", page.nextCursor != null)
            }
        }

    private fun postFromTimelineItem(item: UiTimelineV2): UiTimelineV2.Post? =
        when (item) {
            is UiTimelineV2.Post -> item
            is UiTimelineV2.TimelinePostItem -> item.displayPost
            else -> null
        }

    private fun postJson(post: UiTimelineV2.Post): JsonObject =
        buildJsonObject {
            put("id", post.statusKey.id)
            put("host", post.statusKey.host)
            put("url", postUrl(post))
            put("created_at", post.createdAt.value.toString())
            put("text", post.content.original.innerText)
            put("sensitive", post.sensitive)
            putNullable("content_warning", post.contentWarning?.original?.innerText)
            put("author", post.user?.let(::profileJson) ?: JsonNull)
            put("media", buildJsonArray { post.images.forEach { add(mediaJson(it)) } })
            put(
                "metrics",
                buildJsonObject {
                    put("reply_count", post.actionCount(PostActionFamily.Reply, PostActionFamily.Comment))
                    put("repost_count", post.actionCount(PostActionFamily.Repost, PostActionFamily.Quote))
                    put("like_count", post.actionCount(PostActionFamily.Like, PostActionFamily.Favorite))
                },
            )
        }

    private fun profileJson(profile: UiProfile): JsonObject =
        buildJsonObject {
            put("id", profile.key.id)
            put("host", profile.key.host)
            put("handle", profile.handle.raw)
            put("name", profile.name.innerText)
            putNullable("avatar_url", profile.avatar?.url)
            putNullable("banner_url", profile.banner?.url)
            putNullable("description", profile.description?.innerText)
            put("verified", UiProfile.Mark.Verified in profile.mark)
            put("followers_count", profile.matrices.fansCount)
            put("following_count", profile.matrices.followsCount)
            put("posts_count", profile.matrices.statusesCount)
        }

    private fun mediaJson(media: UiMedia): JsonObject =
        buildJsonObject {
            put(
                "type",
                when (media) {
                    is UiMedia.Image -> "image"
                    is UiMedia.Video -> "video"
                    is UiMedia.Gif -> "gif"
                    is UiMedia.Ugoira -> "ugoira"
                    is UiMedia.Audio -> "audio"
                },
            )
            put("url", media.url)
            putNullable("description", media.description)
            when (media) {
                is UiMedia.Image -> put("preview_url", media.previewUrl)
                is UiMedia.Video -> put("preview_url", media.thumbnailUrl)
                is UiMedia.Gif -> put("preview_url", media.previewUrl)
                is UiMedia.Audio -> putNullable("preview_url", media.previewUrl)
                else -> {}
            }
        }

    private fun postUrl(post: UiTimelineV2.Post): String {
        val handle = post.user?.handleWithoutAt
        return if (handle.isNullOrBlank()) {
            "https://${post.statusKey.host}/i/status/${post.statusKey.id}"
        } else {
            "https://${post.statusKey.host}/$handle/status/${post.statusKey.id}"
        }
    }

    private fun UiTimelineV2.Post.actionCount(vararg families: PostActionFamily): Long {
        fun count(action: ActionMenu): Long? =
            when (action) {
                is ActionMenu.Item -> action.count?.value?.takeIf { action.actionFamily in families }
                is ActionMenu.Group -> count(action.displayItem) ?: action.actions.firstNotNullOfOrNull(::count)
                ActionMenu.Divider -> null
            }
        return actions.firstNotNullOfOrNull(::count) ?: 0L
    }

    private fun SearchRequest.pagingRequest(): PagingRequest = cursor?.let(PagingRequest::Append) ?: PagingRequest.Refresh

    private fun JsonObjectBuilder.putNullable(
        key: String,
        value: String?,
    ) {
        if (value == null) put(key, JsonNull) else put(key, value)
    }

    private fun isPrivateClient(address: InetAddress): Boolean =
        address.isLoopbackAddress || address.isSiteLocalAddress || address.isLinkLocalAddress

    private fun isAuthorized(authorization: String?): Boolean {
        if (!authenticationEnabled) return true
        val expected = token ?: return false
        if (authorization?.startsWith("Bearer ") != true) return false
        return MessageDigest.isEqual(
            expected.toByteArray(StandardCharsets.UTF_8),
            authorization.removePrefix("Bearer ").toByteArray(StandardCharsets.UTF_8),
        )
    }

    private fun getOrCreateToken(): String {
        preferences.get(TOKEN_KEY, null)?.takeIf(String::isNotBlank)?.let { return it }
        val generated = UUID.randomUUID().toString().replace("-", "") + UUID.randomUUID().toString().replace("-", "")
        preferences.put(TOKEN_KEY, generated)
        return generated
    }

    private fun writeError(
        output: OutputStream,
        status: Int,
        message: String,
    ) = writeJson(
        output,
        status,
        buildJsonObject {
            put("error", reason(status))
            put("code", status)
            put("message", message)
        },
    )

    private fun writeJson(
        output: OutputStream,
        status: Int,
        body: JsonElement,
    ) {
        val bytes = if (status == 204) ByteArray(0) else body.toString().toByteArray(StandardCharsets.UTF_8)
        val headers =
            buildString {
                append("HTTP/1.1 $status ${reason(status)}\r\n")
                append("Content-Type: application/json; charset=utf-8\r\n")
                append("Content-Length: ${bytes.size}\r\n")
                append("Access-Control-Allow-Origin: *\r\n")
                append("Access-Control-Allow-Headers: Authorization, Content-Type\r\n")
                append("Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n")
                append("Connection: close\r\n\r\n")
            }
        output.write(headers.toByteArray(StandardCharsets.US_ASCII))
        output.write(bytes)
        output.flush()
    }

    private fun reason(status: Int): String =
        when (status) {
            200 -> "OK"
            204 -> "No Content"
            400 -> "Bad Request"
            401 -> "Unauthorized"
            403 -> "Forbidden"
            404 -> "Not Found"
            409 -> "Conflict"
            413 -> "Payload Too Large"
            429 -> "Too Many Requests"
            else -> "Internal Server Error"
        }

    private data class SearchRequest(
        val query: String,
        val accountId: String?,
        val accountHost: String?,
        val limit: Int,
        val cursor: String?,
    ) {
        companion object {
            fun parse(body: ByteArray): SearchRequest {
                if (body.isEmpty()) throw ApiException(400, "JSON request body is required")
                val root =
                    try {
                        json.parseToJsonElement(body.toString(StandardCharsets.UTF_8)).jsonObject
                    } catch (_: Exception) {
                        throw ApiException(400, "Malformed JSON request body")
                    }
                val query = root.string("query")?.trim().orEmpty()
                if (query.isEmpty()) throw ApiException(400, "query is required")
                if (query.length > 1_024) throw ApiException(400, "query is too long")
                val limit = root["limit"]?.jsonPrimitive?.intOrNull ?: 20
                if (limit !in 1..MAX_LIMIT) throw ApiException(400, "limit must be between 1 and $MAX_LIMIT")
                return SearchRequest(
                    query = query,
                    accountId = root.string("account_id")?.trim()?.takeIf(String::isNotEmpty),
                    accountHost = root.string("account_host")?.trim()?.takeIf(String::isNotEmpty),
                    limit = limit,
                    cursor = root.string("cursor")?.trim()?.takeIf(String::isNotEmpty),
                )
            }

            private fun JsonObject.string(key: String): String? = this[key]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        }
    }

    private data class UpdateRequest(
        val zipUrl: String,
        val expectedVersionCode: Int?,
    ) {
        companion object {
            fun parse(body: ByteArray): UpdateRequest {
                if (body.isEmpty()) throw ApiException(400, "JSON request body is required")
                val root =
                    try {
                        json.parseToJsonElement(body.toString(StandardCharsets.UTF_8)).jsonObject
                    } catch (_: Exception) {
                        throw ApiException(400, "Malformed JSON request body")
                    }
                val zipUrl = root.string("zip_url")?.trim().orEmpty()
                if (!zipUrl.startsWith("http://") && !zipUrl.startsWith("https://")) {
                    throw ApiException(400, "zip_url must be an http(s) URL")
                }
                return UpdateRequest(
                    zipUrl = zipUrl,
                    expectedVersionCode = root["expected_version_code"]?.jsonPrimitive?.intOrNull,
                )
            }

            private fun JsonObject.string(key: String): String? = this[key]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        }
    }

    private class ApiException(
        val status: Int,
        message: String,
    ) : RuntimeException(message)

    private data class StatusRepliesRequest(
        val statusId: String,
        val accountId: String?,
        val accountHost: String?,
        val limit: Int,
        val cursor: String?,
    ) {
        companion object {
            fun parse(body: ByteArray): StatusRepliesRequest {
                if (body.isEmpty()) throw ApiException(400, "JSON request body is required")
                val root =
                    try {
                        json.parseToJsonElement(body.toString(StandardCharsets.UTF_8)).jsonObject
                    } catch (_: Exception) {
                        throw ApiException(400, "Malformed JSON request body")
                    }
                val statusId = root.string("status_id")?.trim().orEmpty()
                if (statusId.isEmpty()) throw ApiException(400, "status_id is required")
                if (!statusId.all(Char::isDigit)) throw ApiException(400, "status_id must be numeric")
                val limit = root["limit"]?.jsonPrimitive?.intOrNull ?: 20
                if (limit !in 1..MAX_LIMIT) throw ApiException(400, "limit must be between 1 and $MAX_LIMIT")
                return StatusRepliesRequest(
                    statusId = statusId,
                    accountId = root.string("account_id")?.trim()?.takeIf(String::isNotEmpty),
                    accountHost = root.string("account_host")?.trim()?.takeIf(String::isNotEmpty),
                    limit = limit,
                    cursor = root.string("cursor")?.trim()?.takeIf(String::isNotEmpty),
                )
            }

            private fun JsonObject.string(key: String): String? = this[key]?.takeUnless { it is JsonNull }?.jsonPrimitive?.contentOrNull
        }
    }

    private data class HttpRequest(
        val method: String,
        val path: String,
        val headers: Map<String, String>,
        val body: ByteArray,
    ) {
        companion object {
            fun read(input: InputStream): HttpRequest {
                val requestLine = readLine(input) ?: throw EOFException("Missing HTTP request line")
                val parts = requestLine.split(' ')
                if (parts.size != 3) throw ApiException(400, "Malformed HTTP request line")
                val headers = linkedMapOf<String, String>()
                var headerCount = 0
                while (true) {
                    val line = readLine(input) ?: throw EOFException("Unexpected end of headers")
                    if (line.isEmpty()) break
                    headerCount += 1
                    if (headerCount > MAX_HEADER_COUNT) throw ApiException(400, "Too many HTTP headers")
                    val separator = line.indexOf(':')
                    if (separator <= 0) throw ApiException(400, "Malformed HTTP header")
                    headers[line.substring(0, separator).trim().lowercase()] = line.substring(separator + 1).trim()
                }
                val contentLength = headers["content-length"]?.toIntOrNull() ?: 0
                if (contentLength !in 0..MAX_REQUEST_BODY_BYTES) throw ApiException(413, "Request body is too large")
                val body = ByteArray(contentLength)
                var offset = 0
                while (offset < body.size) {
                    val count = input.read(body, offset, body.size - offset)
                    if (count < 0) throw EOFException("Client disconnected before sending the request body")
                    offset += count
                }
                val rawPath = parts[1]
                return HttpRequest(parts[0].uppercase(), rawPath.substringBefore('?'), headers, body)
            }

            private fun readLine(input: InputStream): String? {
                val output = ByteArrayOutputStream()
                while (output.size() <= MAX_HEADER_LINE_BYTES) {
                    val value = input.read()
                    if (value < 0) return if (output.size() == 0) null else throw EOFException("Unexpected end of line")
                    if (value == '\n'.code) {
                        val bytes = output.toByteArray()
                        val size = if (bytes.isNotEmpty() && bytes.last() == '\r'.code.toByte()) bytes.size - 1 else bytes.size
                        return String(bytes, 0, size, StandardCharsets.US_ASCII)
                    }
                    output.write(value)
                }
                throw ApiException(400, "HTTP header line is too long")
            }
        }
    }
}
