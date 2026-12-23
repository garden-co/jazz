# Environment variables

| Variable | CLI flag | Default | Description |
|----------|----------|---------|-------------|
| `JAZZ_BACKEND_SECRET` | `--backend-secret` | — | Secret for backend session impersonation |
| `JAZZ_ADMIN_SECRET` | `--admin-secret` | — | Secret for admin operations (schema/policy sync) |
| `JAZZ_AUTHORITY_NAMESPACE` | — | Generated once per store | Native server only. Supply the same UUID to cores of one logical database. A different stored UUID or invalid setting prevents startup. Generate a new UUID when starting a new history, even with the same app ID. |
| `JAZZ_SLOW_QUERY_MS` | — | `50` | Server only: log query shapes whose runs take at least this long, naming the app, with their plan and an index hint. The first slow shape is logged at once, later ones at most every 10 s. `0` turns the log off. Clients set the same threshold with `slowQueryThresholdMs` in their config |
| `JAZZ_PURGE_HORIZON_MS` | — | `2592000000` (30 days) | Server only: how long a deleted space-key delivery is kept before the server removes it, with its history. A device offline for longer rereads its delivery rows in full when it returns. `0` removes it at the next tick. A value that is not a whole number of milliseconds stops the server at startup. Only the native server (`jazz-server`) reads it: other hosts, such as the Durable Object host, always use the 30-day default |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | — | When set, enables OpenTelemetry trace + log export via OTLP/HTTP. Stdout keeps emitting human-readable logs. |
