## Overview

[Monte Carlo](https://www.montecarlodata.com/) is a data observability platform that monitors warehouse and lake tables for freshness, volume, schema and field-quality issues and raises alerts/incidents when they breach.

This connector ingests Monte Carlo **monitors**, **custom (SQL) rules** and **alerts/incidents** and models them as DataHub **Assertions**, so the native "Validation" tab on a dataset reflects Monte Carlo's observability coverage and incident history.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"montecarlo"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | Platform of every emitted assertion. |
| Monitor | [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | One `CUSTOM` assertion per monitor; pattern-scoped TABLE monitors emit one per covered dataset. Native `comparisons` mapped to structured `CustomAssertionInfo` fields. Requires `include_assertions` (default `true`). |
| Custom (SQL) rule | [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | One `CUSTOM` assertion per rule; SQL captured in `customAssertion.logic`. Requires `include_assertions` (default `true`). |
| Monitored asset (MCON) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as the assertion's entity; resolved via `getTable` and `connection_to_platform_map`. Its subtype is set by that platform's own source. |
| Alert / Incident | `assertionRunEvent` (failure) on the assertion | Requires `include_alerts` (default `true`), within `alerts_lookback_days` (default `30`). |
| Alert / Incident | [Incident](../../metamodel/entities/incident.md) (subtype: —) | `CUSTOM` incident on the dataset, sourced from the failing assertion (`ASSERTION_FAILURE`). Opt-in via `emit_incidents_on_failure` (default `false`). |
| Monitor run (job execution) | `assertionRunEvent` (success) on the assertion | The latest run carries the measured metric value. Opt-in via `run_events_lookback_days` (default unset). |
| Platform instance | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Set on assertions when `platform_instance` is configured. |

Every monitor/rule is modeled as a `CUSTOM` assertion (matching the established connector pattern, e.g. Snowflake DMFs and dbt tests). The Monte Carlo native `comparisons` data is mapped onto DataHub's structured `CustomAssertionInfo` fields (`scope`, `operator`, `aggregation`, `fields`, `parameters`) so Monte Carlo assertions render through the same shared description component as dbt and Great Expectations. The native type, severity, resource id and data-quality dimension are carried on `nativeType`/`nativeParameters`; `customProperties` keeps only the `mc_monitor_uuid` correlation key.
