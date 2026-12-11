<h1 align="center">Kast</h1>

<p align="center">
  A self-hosted implementation of Pusher Channels Protocol v7, written in Go.
</p>

<p align="center">
  <a href="https://github.com/SadeghPM/kast/actions"><img src="https://img.shields.io/github/actions/workflow/status/SadeghPM/kast/compat.yml?branch=main&style=flat-square&color=FF2D20" alt="Build Status"></a>
  <a href="https://github.com/SadeghPM/kast/releases"><img src="https://img.shields.io/github/v/release/SadeghPM/kast?style=flat-square&color=FF2D20" alt="Latest Release"></a>
  <a href="https://golang.org"><img src="https://img.shields.io/badge/Go-1.24+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go Version"></a>
</p>

---

Kast delivers real-time events over WebSockets and exposes a signed HTTP API for publishing events and querying channel state. One instance can host multiple apps with separate credentials, channels, and connections. Connection, subscription, and cache state live in memory.

## Protocol support

| Area | Supported behavior |
| :--- | :--- |
| WebSockets | Protocol v7 connections, heartbeats, and connection quotas |
| Channels | Public, private, presence, and cache channels, plus opt-in subscription counts |
| Events | Server publishing, batch publishing, socket exclusion, and client events on private and presence channels |
| User authentication | Sign-in, watchlists, server-to-user messages, and user connection termination |
| Signed HTTP API | Event publishing, channel information, and presence user queries |
| Webhooks | Channel occupancy, presence membership, client events, subscription counts, and cache misses |

The [compatibility suite](compat/) exercises Kast using the official `pusher-js` and Node.js server SDKs.

Cache channels retain at most 1,024 payloads per app for up to 30 minutes. At capacity, a new entry evicts the oldest cached update. Webhook deliveries already in flight can finish after a credential or endpoint change. Queued work is skipped if its app generation or endpoint is no longer current.

---

## Installation

### Method 1: Automatic Installer (Recommended)

To download, configure, and install Kast as a systemd service on Linux, run the following command:

```bash
curl -sSL https://raw.githubusercontent.com/SadeghPM/kast/main/install.sh | sudo bash
```

The script installs the latest Linux x86_64 or arm64 release, prompts for configuration, and installs the systemd service. Configuration lives at `/opt/kast/config/config.yaml`. The installer verifies the release archive, checks `/health` after restart, and restores the previous installation if startup fails. The dashboard and metrics listeners bind to loopback by default. On other platforms, build from source with `go build .`.

To **update** an existing installation to the latest release while keeping your current `config.yaml`, re-run the installer with `--update`. The installer copies an existing `/opt/kast/config.yaml` to the new config directory when needed.

```bash
curl -sSL https://raw.githubusercontent.com/SadeghPM/kast/main/install.sh | sudo bash -s -- --update
```

### Method 2: Manual Binary Installation

1. Download the latest Linux x86_64 or arm64 binary from the [GitHub Releases](https://github.com/SadeghPM/kast/releases) page, or build from source with `go build .`.
2. Place the binary in your desired installation directory (e.g., `/usr/local/bin` or `/opt/kast`).
3. Create a `config.yaml` file in the same directory. Here is an example configuration:

```yaml
port: "6001"
metrics_port: "9601"
dashboard_port: "5174"
host: "https://pusher.example.com"
admin_token: "REPLACE_WITH_A_LONG_RANDOM_TOKEN"
# Only needed when the dashboard is behind a reverse proxy you control.
# X-Forwarded-For is ignored unless the direct peer is in this list.
# trusted_proxies: ["127.0.0.1/32", "::1/128"]
debug: false
apps:
  - app_id: "your-app-id-1"
    app_key: "REPLACE_WITH_A_RANDOM_APP_KEY"
    app_secret: "REPLACE_WITH_A_RANDOM_APP_SECRET"
    allowed_origins: ["http://localhost:3000", "https://your-production-app.com"]
    # Optional: cap concurrent WebSocket connections for this app.
    # 0 or omitted means unlimited; excess connections close with code 4004.
    max_connections: 0
```

> [!NOTE]
> `host` is the public base URL of the Pusher server. It is shown as the **Pusher URL** in each tenant's App credentials so third-party apps can connect in production. Use the full `https://` URL with no path. If omitted, it defaults to `http://localhost:<port>`.
>
> If `allowed_origins` is empty or omitted, the server will allow connections from any origin.
>
> `admin_token` must be a long random value; known placeholder tokens are rejected on startup. Webhook URLs must be `http(s)` URLs without credentials and may not point at localhost or private/link-local addresses (SSRF protection). App IDs must be 2–64 character lowercase slugs; existing configs with other IDs must be renamed before upgrading.
>
> Replace each example credential with a randomly generated value. For example, run `openssl rand -hex 24` once for each credential.
>
> If the dashboard runs behind a reverse proxy, set `trusted_proxies` to the proxy's IPs/CIDRs so per-IP login rate limiting sees the real client address. Leave it empty when clients connect directly.
>
> Changes to listener ports require a server restart. Use `-dashboard-bind` and `-metrics-bind` to change the loopback bind addresses.
>
> The dashboard edits app mappings in an explicit YAML `apps` sequence. Edit aliased or inherited app definitions in the config file.

4. Run the server binary:

```bash
./kast
```

### Method 3: Docker

```bash
docker pull ghcr.io/sadeghpm/kast:latest
```

Create `config/config.yaml` (see the example above), then run:

```bash
docker run -d \
  -p 6001:6001 -p 127.0.0.1:5174:5174 -p 127.0.0.1:9601:9601 \
  -v ./config:/app/config \
  ghcr.io/sadeghpm/kast:latest
```

Or use the included `docker-compose.yml`:

```bash
docker compose up -d
```

The image reads `/app/config/config.yaml`. Mount the config directory with write access so the dashboard can save updates by atomic file replacement. If you previously mounted a single file, copy that file into `config/config.yaml` before restarting with the new mount.

## Connect clients and publishers

Point your Pusher client SDK at your Kast host and port and supply the app's `app_key`. The client connects to `/app/<app_key>?protocol=7` over WebSocket. Configure your application's authorization endpoint for private and presence subscriptions, and its user authentication endpoint if you use sign-in.

Point your server SDK at the same host and port and configure `app_id`, `app_key`, and `app_secret`. Publish through `POST /apps/<app_id>/events` or `POST /apps/<app_id>/batch_events`. Keep `app_secret` on your application server, where it signs requests and authorization responses.

---

## Web Interface

The dashboard port serves the admin control room at `http://localhost:5174/` (and `/admin`).

- **Authentication**: Sign in with the `admin_token` from `config.yaml`. The dashboard keeps it in memory for the current page and sends it in an `Authorization: Bearer` header. The debug console uses short-lived, single-use tickets. Repeated bearer failures are rate-limited. Set `trusted_proxies` when a reverse proxy provides the client IP.

With the control room, you can:
- Create, switch and delete tenants without restarting the server.
- Inspect connection, subscription, and publish activity, with pause, resume, and filtering for the live event stream.
- Trigger test events to verify connection state.
- Copy app credentials — including the public **Pusher URL** from `host` — and edit allowed origins and webhook URLs.
- Toggle between dark and light themes.

---

## Observability & Metrics

The server exports Prometheus metrics on port `9601` by default (at the `/metrics` endpoint).

### Health check

The main server exposes an unauthenticated `GET /health` endpoint on its own port (default `6001`). It returns `200` with a JSON body. The installer uses it to verify that the service is running after restart.

```json
{"status":"ok","apps_count":2}
```

The dashboard port additionally provides `GET /api/health` (default `5174`, also unauthenticated). It reports only `status` and `apps_count` — no port, host or other deployment details.

The following metrics are exported:

| Metric | Type | Description |
| :--- | :--- | :--- |
| `pusher_active_connections` | Gauge | Current number of active WebSocket connections per app. |
| `pusher_channels_active` | Gauge | Current number of active channels per app. |
| `pusher_messages_published_total` | Counter | Accepted application events per app, counted once per destination channel. |
| `pusher_messages_enqueued_total` | Counter | Channel event frames queued for individual WebSocket clients. |
| `pusher_rest_api_events_total` | Counter | Total number of events published via the REST API per app. |
| `pusher_websocket_errors_total` | Counter | Total number of WebSocket errors per app (broken down by read/write/ping). |
| `pusher_messages_dropped_total` | Counter | Client disconnections caused by full outbound buffers, per app. |

---

## Contributing

Thank you for considering contributing to Kast! You can contribute by opening issues, submitting pull requests, or improving documentation.

## License

Kast is licensed under the [GNU General Public License, version 3](LICENSE) (GPL-3.0-only).
