<h1 align="center">Kast</h1>

<p align="center">A self-hosted Pusher Channels server, written in Go.</p>

<p align="center">
  <a href="https://github.com/SadeghPM/kast/actions/workflows/compat.yml"><img src="https://img.shields.io/github/actions/workflow/status/SadeghPM/kast/compat.yml?branch=main&style=flat-square&color=FF2D20" alt="Compatibility Tests"></a>
  <a href="https://github.com/SadeghPM/kast/releases"><img src="https://img.shields.io/github/v/release/SadeghPM/kast?style=flat-square&color=FF2D20" alt="Latest Release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-GPL--3.0--only-FF2D20?style=flat-square" alt="License"></a>
</p>

## About Kast

Point your existing Pusher SDKs at Kast and keep your application's broadcasting code. A single Kast instance can serve multiple apps, each with its own credentials, allowed origins, and webhooks.

Kast supports public, private, presence, and cache channels, along with client events, batch publishing, and user sign-in. Connection, subscription, and cache state are held in memory. The [compatibility suite](compat/) runs against the official Pusher JavaScript and Node.js SDKs.

## Installation

### Linux

Install the latest release as a systemd service on Linux (x86_64 or arm64):

```bash
curl -sSL https://raw.githubusercontent.com/SadeghPM/kast/main/install.sh | sudo bash
```

The installer prompts for configuration and saves it to `/opt/kast/config/config.yaml`. To update while keeping your configuration, run:

```bash
curl -sSL https://raw.githubusercontent.com/SadeghPM/kast/main/install.sh | sudo bash -s -- --update
```

### Docker

From the repository, create `config/config.yaml` using the example below, then start Kast:

```bash
docker compose up -d
```

The [Compose file](docker-compose.yml) uses `ghcr.io/sadeghpm/kast:latest` and mounts `./config` at `/app/config`. Keep the directory writable if you want to manage apps from the dashboard.

### Standalone Binary

Download a binary from [GitHub Releases](https://github.com/SadeghPM/kast/releases), or build one from the repository with Go 1.24.3 or later:

```bash
go build -o kast .
```

Start the binary with your configuration file:

```bash
./kast -config config.yaml
```

## Configuration

Replace the example token, key, and secret with separate values generated using `openssl rand -hex 24`:

```yaml
port: "6001"
dashboard_port: "5174"
metrics_port: "9601"
host: "http://localhost:6001"
admin_token: "REPLACE_WITH_A_RANDOM_TOKEN"
# webhook_allowlist: ["172.16.0.0/12", "laravel"]
apps:
  - app_id: "my-app"
    app_key: "REPLACE_WITH_A_RANDOM_KEY"
    app_secret: "REPLACE_WITH_A_RANDOM_SECRET"
    allowed_origins: ["http://localhost:5173"]
```

Set `host` to the public base URL you want the dashboard to show as the **Pusher URL**, such as `https://kast.example.com`. Set `allowed_origins` to your frontend's origins; an empty list allows all origins. Each entry must be an origin (`scheme://host[:port]`); trailing slashes and default ports are normalized, and invalid entries are rejected at startup. Add `max_connections` to an app to cap concurrent connections; `0` means unlimited.

Webhooks may only target public addresses by default. To deliver to a receiver on a private network, list its exact hostname or IP/CIDR range in the top-level `webhook_allowlist` (for example `["10.0.0.0/8", "laravel"]`). Hostname entries trust whatever addresses the name resolves to, so prefer a CIDR when the destination range is fixed. `-allow-local-webhooks` is a shortcut that permits loopback destinations, including `localhost`. Config validation does not resolve DNS; the dispatcher resolves the destination and re-applies the policy when it delivers the webhook.

## Broadcasting with Laravel

If your Laravel app already uses Pusher broadcasting, set the following values in `.env`. Use the credentials from your Kast app:

```dotenv
BROADCAST_CONNECTION=pusher
PUSHER_APP_ID=my-app
PUSHER_APP_KEY=your-kast-app-key
PUSHER_APP_SECRET=your-kast-app-secret
PUSHER_HOST=localhost
PUSHER_PORT=6001
PUSHER_SCHEME=http
```

In your existing Laravel Echo configuration, keep `broadcaster: 'pusher'` and use your Kast app key. For local development, set `wsHost: 'localhost'`, `wsPort: 6001`, and `forceTLS: false`. For a public HTTPS endpoint, set `wsHost` to its hostname, `wssPort` to its public port (typically `443`), and `forceTLS: true`. Keep the app secret on the Laravel server.

Other Pusher SDKs can use the same credentials and Kast endpoint. Keep your application's existing channel authorization for private and presence channels.

## Dashboard

Open [localhost:5174](http://localhost:5174/) and sign in with `admin_token`. Use the dashboard to manage apps and webhooks, copy credentials, inspect live activity, and send test events.

The standalone dashboard and metrics listeners bind to loopback by default. If you put the dashboard behind a reverse proxy, set `trusted_proxies` to that proxy's IP addresses or CIDRs so login rate limiting uses the client IP.

## Health and Metrics

| Endpoint | Default port |
| :--- | :--- |
| `GET /health` | `6001` |
| `GET /api/health` | `5174` |
| `GET /metrics` (Prometheus) | `9601` |

Both health endpoints report the server status and the number of configured apps.

## License

Kast is open-sourced software licensed under the [GNU General Public License v3.0 only](LICENSE).
