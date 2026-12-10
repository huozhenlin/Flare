# Development HTTP API

Debug Android builds expose Flare's authenticated X search through a private-LAN HTTP server.
The server starts with the application process and stops when Android kills that process.

- Default listen address: `0.0.0.0:8890`
- Port: configurable from `Settings` → `HTTP API` (`1024`–`65535`)
- Health: `GET /health` (no authentication)
- Accounts: `GET /v1/accounts`
- Account credentials: `GET /v1/accounts/credential` (always requires bearer authentication, even when authentication is disabled globally)
- Post search: `POST /v1/search/posts`
- User search: `POST /v1/search/users`
- Status replies: `POST /v1/status/replies` (body: `status_id` required, optional `account_id`, `account_host`, `limit`, `cursor`)
- App version: `GET /v1/app/version`
- Self-update: `POST /v1/update/apply` (desktop Windows zip self-update)
- Hub status & snapshot: `GET /v1/hub/status` (always requires bearer authentication)
- Hub config update: `POST /v1/hub/config` (always requires bearer authentication)
- Immediate Hub heartbeat: `POST /v1/hub/heartbeat` (always requires bearer authentication)
- Authentication: `Authorization: Bearer <token>` by default; it can be disabled from `Settings` → `HTTP API`

Bearer-token authentication is enabled by default. The token is generated on first startup, stored
in the private `flare_http_api` shared preferences, shown in `Settings` → `HTTP API`, and printed
in logcat under the `FlareHttpServer` tag. Disabling authentication takes effect immediately; changing
the port persists the new value and restarts the server. Only loopback, link-local,
or private-LAN clients are accepted. The API is not started in release builds.

Example:

```bash
adb logcat -s FlareHttpServer
curl http://PHONE_IP:8890/health
curl http://PHONE_IP:8890/v1/accounts -H 'Authorization: Bearer TOKEN'
curl http://PHONE_IP:8890/v1/search/posts \
  -H 'Authorization: Bearer TOKEN' \
  -H 'Content-Type: application/json' \
  --data '{"query":"open source","limit":20}'
```

Select a specific logged-in X account with `account_id` and optionally `account_host`. Pass the
returned `next_cursor` as `cursor` to load the next page. The current X data source searches the
`Top` product for posts and the `People` product for users.

`GET /v1/accounts/credential` exports the stored X web session cookie (`auth_token` + `ct0`) of
every logged-in X account, so an external worker can issue authenticated requests without keeping
this app process online. The endpoint refuses to serve when authentication is globally disabled:
session cookies are bearer-equivalent credentials and must never be served unauthenticated.

Example:

```bash
curl http://PHONE_IP:8890/v1/accounts/credential -H 'Authorization: Bearer TOKEN'
```

```json
{
  "api_version": 1,
  "node_id": "DESKTOP-NODE:8890",
  "client_fingerprint": {
    "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)...",
    "sec_ch_ua": "\"Chromium\";v=\"116\", \"Not)A;Brand\";v=\"24\", \"Google Chrome\";v=\"116\"",
    "sec_ch_ua_platform": "\"Windows\"",
    "client_language": "en",
    "bearer_token": "AAAAAAAAAAAAAAAAAAAAANRILg..."
  },
  "credentials": [
    {
      "account_id": "1860000000000000000",
      "host": "x.com",
      "platform": "xQt",
      "session_cookie": "auth_token=...; ct0=...",
      "auth_token": "...",
      "ct0": "...",
      "proxy": {
        "policy_mode": "PROXY",
        "effective_mode": "PROXY",
        "protocol": "HTTP",
        "host": "11.9.5.202",
        "port": 18081,
        "proxy_url": "http://11.9.5.202:18081"
      }
    }
  ]
}
```

## SpiderHub Heartbeat Reporter

Desktop builds automatically report node health, app version, X client fingerprint, per-account
proxy configuration, and full session cookies to SpiderHub (`POST /internal/v1/nodes/heartbeat`)
every 30 seconds by default (`http://11.9.5.202:8830`). You can configure `hub_url`, `node_id`,
`hub_token`, `heartbeat_enabled`, and `heartbeat_interval_sec` in `Settings` → `HTTP API` or via
`POST /v1/hub/config`.
