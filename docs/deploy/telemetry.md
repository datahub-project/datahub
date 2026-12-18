---
description: "Overview of DataHub Telemetry, the anonymous usage data the project collects, and instructions for opting out."
---

# DataHub Telemetry

## Overview of DataHub Telemetry

To effectively build and maintain the DataHub Project, we must understand how end-users work within DataHub. Beginning in version 0.8.35, DataHub collects anonymous usage statistics and errors to inform our roadmap priorities and to enable us to proactively address errors.

Both the DataHub backend and the ingestion framework collect telemetry.

## DataHub Backend Telemetry

Deployments are assigned a UUID which is sent along with event details, Java version, OS, and timestamp.
The source code is available [here](../../metadata-service/factories/src/main/java/com/linkedin/gms/factory/telemetry/TelemetryUtils.java).

## Ingestion Framework Telemetry

The ingestion framework collects telemetry including CLI invocations, source/sink types, error types, versions, and timestamps. If you run with `datahub --debug`, all telemetry calls will be logged.

On first invocation, the CLI will generate a randomized UUID, which will be sent alongside every telemetry event. This config is stored in `~/.datahub/telemetry-config.json`.

The source code is available [here](../../metadata-ingestion/src/datahub/telemetry/telemetry.py).

## MCP Server Telemetry

The [MCP server](../features/feature-guides/mcp.md#self-hosted-mcp-server-usage) (`datahub-ai-service` and the local `datahub-mcp-stdio`) sends one event when it starts and one per tool call: the tool, the MCP client's name, version and user agent, timings, the result's size, the error's class, the GMS version and server type (`DATAHUB_SERVER_TYPE`), and which server sent it. Events never include tool arguments, results, error messages, or who called, and are sent best-effort in the background.

They are separate from the usage events `datahub-ai-service` records in your own DataHub, which do name the caller. Turn those off with `DATAHUB_AI_USAGE_EVENTS_ENABLED=false`.

## Disabling Telemetry

Telemetry is enabled by default. While we are careful to anonymize all telemetry data and encourage users to keep it enabled so that we can improve DataHub, we understand that some users may wish to disable it.

You can disable backend telemetry by setting the `DATAHUB_TELEMETRY_ENABLED` environment variable to `false`. You'll need to set this on the datahub-gms, datahub-actions and datahub-ai-service containers, and for the local `datahub-mcp-stdio` server, in the environment your MCP client starts it with.

If you're using the DataHub CLI, ingestion framework telemetry will be disabled when the `DATAHUB_TELEMETRY_ENABLED` environment variable is set to `false`. To persist this change, set `DATAHUB_TELEMETRY_ENABLED=false` in your shell profile.
