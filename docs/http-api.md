# Development HTTP API

Debug Android builds expose Flare's authenticated X search through a private-LAN HTTP server.
The server starts with the application process and stops when Android kills that process.

- Default listen address: `0.0.0.0:8890`
- Port: configurable from `Settings` → `HTTP API` (`1024`–`65535`)
- Health: `GET /health` (no authentication)
- Accounts: `GET /v1/accounts`
- Post search: `POST /v1/search/posts`
- User search: `POST /v1/search/users`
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
