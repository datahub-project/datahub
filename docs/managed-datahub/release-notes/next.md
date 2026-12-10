---
description: "Preview of upcoming DataHub Cloud features and changes planned for the next scheduled release."
---

# Next

:::info

<!-- This contains detailed release notes, but there is also an [announcement blog post](https://datahub.com/blog/next/) that covers the highlights. -->

:::

#### Release Availability Date

TBD

#### Recommended Versions

- **CLI/SDK**: TBD
- **Remote Executor**:
  - **Image**: TBD
  - **Helm chart**: TBD ([`datahub-executor-worker`](https://executor-helm.acryl.io/index.yaml) from `https://executor-helm.acryl.io`)
- **On-Prem Versions**:
  - **Helm**: TBD ([`acryl-datahub`](https://helm.acryl.io/index.yaml) from `https://helm.acryl.io`)
  - **API Gateway**: TBD

## Release Changelog

### Next

Breaking Changes:

- **(UI / Lineage)** The `LINEAGE_GRAPH_V2` and `LINEAGE_GRAPH_V3` feature flags (GMS environment variables) have been removed, along with the older lineage graph visualizations they gated. DataHub now always renders the latest lineage graph experience. **Action:** if you set `LINEAGE_GRAPH_V2` or `LINEAGE_GRAPH_V3` in your GMS environment or Helm values, remove them — they are no longer recognized. There is no longer a way to switch back to the previous lineage visualizations.
- **(Remote Executor)** SQS executors now run the ingestion-log garbage collector, which is on by default (`DATAHUB_EXECUTOR_LOG_GC_ENABLED=true`). Until now only Kafka executors ran it. A minute after the executor starts, and every hour after that, it deletes per-run log folders under `/tmp/datahub/logs/` that are older than 14 days, then the oldest folders while the directory is over 10 GB. Folders written in the last hour are kept. **Action:** none for most deployments. To keep all local logs, set `DATAHUB_EXECUTOR_LOG_GC_ENABLED=false` on the executor. See [Remote Executor best practices → Storage](../remote-executor/best-practices.md#storage).
- **(OpenAPI)** A synchronous single-aspect POST to OpenAPI v3 that is skipped by a conditional header, such as `If-None-Match: *` when the aspect already exists, now returns 204 instead of 404. On OpenAPI v1 and v2, a proposal GMS can't accept now returns 400, or 422 if it fails validation (for example, an unknown aspect), instead of 500. **Action:** clients that treated the 404 as "aspect already exists", or retried the 500, should handle 204, 400 and 422 instead.

New Features:

- **(Remote Executor) Dynamic ingestion virtual environments now hardlink from the `uv` cache by default**, sharply reducing ephemeral-storage growth. The DataHub-provided Remote Executor Helm chart, Terraform module, and CloudFormation template now set `UV_LINK_MODE=hardlink`, so venvs built for non-[bundled](/docs/docker/bundled-ingestion-venvs.md) runs link their package files from the shared cache instead of copying them — many concurrent or successive runs that share dependencies no longer each consume a full copy. **Action:** none for standard deployments. If you place `/tmp` and the `uv` cache on **separate** volumes, review [Remote Executor best practices → Ingestion virtual environments and the uv cache](../remote-executor/best-practices.md#ingestion-virtual-environments-and-the-uv-cache) to preserve the savings. If you run with a **read-only root filesystem**, follow [Read-only root filesystem](../remote-executor/best-practices.md#read-only-root-filesystem) — otherwise dynamic venv builds fail. Set `UV_LINK_MODE=copy` to opt out.
- **(Remote Executor) Read-only root filesystem on ECS.** The Terraform module (`readonly_root_filesystem`) and the CloudFormation template (`ReadonlyRootFilesystem`) can now run the Remote Executor with a read-only root filesystem, as Kubernetes deployments already can. The setting adds a writable `/tmp` volume, sets `HOME=/tmp` and `UV_CACHE_DIR=/tmp/uv-cache`, and turns ECS Exec off. **Action:** if you already run Kubernetes with a read-only root filesystem, also set `HOME=/tmp`. Otherwise none; it is off by default. See [Remote Executor best practices → Read-only root filesystem](../remote-executor/best-practices.md#read-only-root-filesystem).
- **(GMS / Conditional writes) Writes that only update existing entities.** A new MCP header, `If-Entity-Exists: true`, drops a write when the entity doesn't exist, instead of creating it. An automation reacting to an earlier event can use it so that a write landing after a hard delete doesn't bring the entity back with a single aspect. See [Conditional Writes → If-Entity-Exists](../../advanced/mcp-mcl.md#if-entity-exists).
- **(Notifications / Proposals) Daily proposal digest.** Admins can choose how often people hear about proposals assigned to them, from the new **Proposal notifications** setting in **Settings > Notifications**. **Immediate** (the default) keeps the per-proposal notifications sent when a proposal is raised and when it is approved or denied. **Daily** sends each assigned person at most one digest a day, by email, Slack or Microsoft Teams according to their own notification settings, listing the proposals raised and decided for them in the last 24 hours and the ones still pending. Notifications about a person's own proposals and the decisions they made, assigned groups' channels and the organization-wide proposal channel are still sent right away. The digest does not catch up: notifications skipped while the setting is **Daily** are not sent after switching back to **Immediate**, and a digest that fails or does not run is not resent. **Action:** none; the default stays **Immediate**. To switch to **Daily**, change the setting in **Settings > Notifications**. If you don't see it, contact your DataHub representative to enable it. See [Change Proposals → Daily Proposal Digest](../change-proposals.md#daily-proposal-digest).

Fixes:

- **(UI / Structured properties)** Search results and lineage graph nodes now load structured properties for every entity type that supports them. Previously the queries listed entity types one by one, so APIs, applications, users, groups, documents, data contracts, metrics, repositories and semantic models were returned without their structured properties.
- **(GMS rate limiting)** Mounted `RATE_LIMITS_CONFIG_FILE` rule lists now apply: policy is loaded once by `RateLimitEffectiveConfig` (Binder + classpath default, file replaces it, `RATE_LIMITS_CONFIG_JSON` overlays) and shared by Hazelcast bootstrap and the engine. Previously `@PropertySource` sat below packaged `application.yaml` and Boot kept the bundled empty `endpoint.rules` list. **Action:** none if the file URI already has a `file:` prefix. Confirm `GET /openapi/v1/rate-limits/config` shows the mounted rules after upgrade.

## Known Issues

- TODO
