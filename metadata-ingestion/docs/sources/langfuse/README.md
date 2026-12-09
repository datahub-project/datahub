## Overview

[Langfuse](https://langfuse.com/) is an open-source LLM observability and evaluation platform. Applications send LLM traces to Langfuse via its SDKs or OpenTelemetry, and Langfuse records the resulting Traces, Observations (spans/generations/events), Scores, and versioned Prompts, all scoped to a Project.

The DataHub integration for Langfuse catalogs a Langfuse project's versioned Prompts as first-class, stale-tracked entities, and surfaces recent Traces and their LLM-call ("generation") Observations as execution records within a configurable rolling time window, with Scores attached as metrics. Datasets, Dataset Runs/Experiments, and Dataset&harr;Trace lineage are not covered by this connector version.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"langfuse"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | |
| `platform_instance` config | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Only when `platform_instance` is set; used in URNs and the `dataPlatformInstance` aspect |
| Langfuse Project | [Container](../../metamodel/entities/container.md) (subtype: `Langfuse Project`) | The single project the API key belongs to; parent of Traces and Prompts |
| Langfuse Trace | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Langfuse Trace`) | Only Traces in the configured rolling `window`; requires `include_traces` (default `true`) |
| Langfuse Observation (type `GENERATION`) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Langfuse Generation`) | Nested under its Trace via `parentInstance`; input lineage to the Prompt version it used. Requires `include_traces` (default `true`) |
| Langfuse Observation (other types, e.g. span/event) | _(not emitted)_ | Only root and `GENERATION` Observations are retrieved from the Langfuse server |
| Langfuse Score | `MLMetric` in `mlTrainingRunProperties` of the target Trace/Generation | Trace- and Observation-level scores only; Session- and Dataset-Run-level scores are dropped (reported). Requires `include_scores` (default `true`) |
| Langfuse Session / User | Custom properties on the Trace | Not separate entities; requires `include_sessions` (default `true`) |
| Langfuse Prompt (per version) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Langfuse Prompt`) | One Dataset per version, in the Project container, linked via a shared Version Set. Requires `include_prompts` (default `true`) |
