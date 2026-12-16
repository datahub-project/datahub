# datahub-ai-service

DataHub's AI service. It serves DataHub's MCP tools (from `datahub-core-mcp-tools`) over streamable
HTTP at `/mcp`, and an unauthenticated `/health` probe.

Authentication follows GMS. When GMS auth is on (`METADATA_SERVICE_AUTH_ENABLED=true`), every
MCP request carries its caller's DataHub personal access token as `Authorization: Bearer <token>`;
the service checks it with GMS and calls DataHub as that caller. When GMS auth is off, no token
is needed and requests run as DataHub's system user, as direct calls to GMS do. The service
never holds a shared or system credential. While GMS can't be reached, or its auth mode can't be
told, `/mcp` answers 503.

While GMS auth is off, anyone who reaches `/mcp` acts as the system user, so `/mcp` answers only
requests addressed to an allowed host (`DATAHUB_AI_ALLOWED_HOSTS`) and, when they carry an
`Origin`, from an allowed origin (`DATAHUB_AI_ALLOWED_ORIGINS`). This stops a web page from
reaching `/mcp` through DNS rebinding; it is not authentication. Behind the DataHub frontend, set
`DATAHUB_AI_TRUSTED_PROXIES` to the frontend so its `X-Forwarded-Host` is believed.

The settings page (**Settings > Platform > AI > MCP Servers**) controls `/mcp`: its master switch
and the Default server's switch (off: `/mcp` answers 404), the Default server's tool selection
(filters both the tool list and direct calls) and its instructions. The service reads GraphQL
`mcpSettings` with the caller's token and shares the validated result with every caller for up to
60 seconds. If the settings can't be read, or don't validate, `/mcp` answers 503 rather than fall
back to defaults the settings may have overridden; a caller GMS refuses gets GMS's 401 or 403.
Full defaults (MCP on, every tool, Large instructions) apply when GMS returns no settings or its
schema has no `mcpSettings` query, and a Default server with no overrides gets the default tools
and instructions. `TOOLS_IS_MUTATION_ENABLED=false` always wins over the selection.

`GET /catalog/tools` lists the tools the settings page can select: each registered tool the
connected GMS can run (every tool while GMS's version can't be read), with its `toolId`, `description`, `category` (`read_only` or `mutation`),
`groups` (e.g. `read_metadata`) and, for version-gated tools, `minVersion`. It ignores the current
selection and leaves out `get_me`, which is always served. Like `/health` it needs no credential,
since it holds only the tools' published metadata; browsers reach it through the frontend's
`/ai/catalog/tools`, which requires a DataHub session.

`/health` reports the auth mode and settings state (`unknown` until the first caller's request
reads them, then `enabled`, `disabled` or `unavailable`) it last saw, for status pages and
debugging. It never shows the settings themselves.

## Run

```bash
export DATAHUB_GMS_URL=http://localhost:8080
datahub-ai-service serve
```

Then point an MCP client at `http://localhost:9005/mcp`, for example:

```bash
claude mcp add --transport http datahub http://localhost:9005/mcp \
  --header "Authorization: Bearer <personal access token>"
```

Or run the image (`docker/datahub-ai-service/Dockerfile`, built with `./gradlew :packages:datahub-ai-service:docker`):

```bash
docker run -p 9005:9005 -e DATAHUB_GMS_URL=http://host.docker.internal:8080 acryldata/datahub-ai-service:head
```

The image runs as a non-root user and reports health from `/health`. Its third-party
dependencies are locked in `docker/datahub-ai-service/requirements.lock`; regenerate it with
`./gradlew :packages:datahub-ai-service:lockfileUpdate`.

## Configuration

| Variable                              | Default                     | Meaning                                                                |
| ------------------------------------- | --------------------------- | ---------------------------------------------------------------------- |
| `DATAHUB_GMS_URL`                     | required                    | GMS base URL; may include a path prefix                                |
| `DATAHUB_AI_HOST`                     | `0.0.0.0`                   | Interface to listen on                                                 |
| `DATAHUB_AI_PORT`                     | `9005`                      | Port to listen on                                                      |
| `DATAHUB_AI_MCP_ENABLED`              | `true`                      | Serve MCP at `/mcp`                                                    |
| `DATAHUB_AI_MCP_RESPONSE_MODE`        | `sse`                       | `sse` streams responses; `json` returns one body                       |
| `DATAHUB_AI_METRICS_ENABLED`          | `true`                      | Serve Prometheus metrics at `/metrics`                                 |
| `DATAHUB_AI_USAGE_EVENTS_ENABLED`     | `true`                      | Record each tool call as a DataHub usage event                         |
| `DATAHUB_AI_AUTH_MODE`                | `auto`                      | `auto` follows GMS; `required` serves `/mcp` only while GMS auth is on |
| `DATAHUB_AI_ALLOWED_HOSTS`            | `localhost,127.0.0.1,[::1]` | Hosts `/mcp` answers while GMS auth is off (`host` or `host:port`)     |
| `DATAHUB_AI_ALLOWED_ORIGINS`          | `http(s)://` those hosts    | Origins `/mcp` accepts while GMS auth is off (`scheme://host[:port]`)  |
| `DATAHUB_AI_TRUSTED_PROXIES`          | none                        | IPs, networks or hostnames whose `X-Forwarded-Host` is believed        |
| `DATAHUB_MCP_TOKEN_CACHE_TTL_SECONDS` | `300`                       | How long a verified token is trusted before checking again             |
| `DATAHUB_AI_GMS_TIMEOUT_SECONDS`      | `30`                        | Connect and read timeout for each GMS request                          |
| `DATAHUB_AI_TOOL_TIME_LIMIT_SECONDS`  | `300`                       | How long one tool call may keep sending requests to GMS                |

`DATAHUB_GMS_TOKEN` is refused: each caller sends their own token.

Requests to GMS are retried only when GMS never ran them (a refused connection or a 429), so
a write is never applied twice.

Use `json` only behind proxies that can't stream responses, and give them idle timeouts longer
than the slowest tool call.

## Usage events

Each served tool call is recorded in DataHub's own usage analytics as a `ToolInvocation` event,
attributed to the caller: the service posts it to GMS's `/openapi/v1/tracking/track` with the
caller's own token, naming the user GMS verified for that token (the system user while GMS auth
is off). The event names the tool, its group (`read` or `write`), the MCP client's name and
version and its HTTP user agent, the duration, the result size and the error's class; never the
tool's arguments, results or error messages. Events are sent in the background and dropped when
GMS can't keep up (see `datahub_ai_usage_events_dropped_total`), so they never slow or fail a
call; sends GMS refuses or that can't reach it are counted in
`datahub_ai_usage_events_failed_total` and logged at most once a minute.

## Metrics

`/metrics` serves Prometheus metrics without authentication, like `/health`; the frontend
doesn't proxy it (only `/mcp` and the tool catalog), so it is reachable only where the service's
own port is. Besides the process metrics:

| Metric                                      | Labels             | Meaning                                                                                               |
| ------------------------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------- |
| `datahub_ai_mcp_tool_calls_total`           | `tool`, `outcome`  | Tool calls; `outcome` is `ok`, `error` or `cancelled`                                                 |
| `datahub_ai_mcp_tool_call_duration_seconds` | `tool`             | Tool call latency                                                                                     |
| `datahub_ai_mcp_auth_failures_total`        | `reason`           | `/mcp` requests refused before reaching a tool                                                        |
| `datahub_ai_gms_request_duration_seconds`   | `endpoint`         | Latency of requests to GMS made for callers, retries included                                         |
| `datahub_ai_gms_request_errors_total`       | `endpoint`, `kind` | Failed GMS requests: `timeout`, `connection`, `rejected`, `throttled`, `client_error`, `server_error` |
| `datahub_ai_usage_events_dropped_total`     |                    | Usage events dropped because the send queue was full                                                  |
| `datahub_ai_usage_events_failed_total`      |                    | Usage events GMS refused or that could not reach it                                                   |

A call to a tool the server doesn't serve is counted under `tool="other"`.

## Telemetry

Like the DataHub CLI, the service sends anonymous usage telemetry: one event when it starts and
one per tool call, with the tool's name, the MCP client's name and version and its HTTP user
agent, timings, result size, the error's class when a call fails, the auth and response modes,
and the GMS version, server type and anonymous telemetry id (`server_id`, as the DataHub CLI
reports it). The service has no credential of its own, so it reads that id once, with the
token of the first caller whose tool call it records, and keeps it. Events never include tool
arguments, results, error messages or who called. Turn them off with
`DATAHUB_TELEMETRY_ENABLED=false`.

## Development

```bash
../../gradlew :packages:datahub-ai-service:lintFix
../../gradlew :packages:datahub-ai-service:lint
../../gradlew :packages:datahub-ai-service:testQuick
```
