---
description: "Add stateful ingestion support to a DataHub source connector for stale metadata removal and incremental ingestion."
---

# Adding Stateful Ingestion to a Source

Currently, datahub supports the [Stale Metadata Removal](./stateful.md#stale-entity-removal) and
the [Redundant Run Elimination](./stateful.md#redundant-run-elimination) use-cases on top of the more generic stateful ingestion
capability available for the sources. This document describes how to add support for these two use-cases to new sources.

## Adding Stale Metadata Removal to a Source

Adding the stale metadata removal use-case to a new source involves modifying the source config, source report, and the source itself.

For a full example of all changes required: [Adding stale metadata removal to the MongoDB source](https://github.com/datahub-project/datahub/pull/9118).

The [datahub.ingestion.source.state.stale_entity_removal_handler](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/stale_entity_removal_handler.py) module provides the supporting infrastructure for all the steps described
above and substantially simplifies the implementation on the source side. Below is a detailed explanation of each of these
steps along with examples.

### 1. Modify the source config

The source's config must inherit from `StatefulIngestionConfigBase`, and should declare a field named `stateful_ingestion` of type `Optional[StatefulStaleMetadataRemovalConfig]`.

Example:

```python
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
    StatefulIngestionConfigBase,
)

class MySourceConfig(StatefulIngestionConfigBase):
    # ...<other config params>...

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None
```

### 2. Modify the source report

The report class of the source should inherit from `StaleEntityRemovalSourceReport` instead of `SourceReport`.

```python
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)

@dataclass
class MySourceReport(StatefulIngestionReport):
    # <other fields here>
    pass
```

### 3. Modify the source

1. The source must inherit from `StatefulIngestionSourceBase` instead of `Source`.
2. No `get_workunit_processors()` override is needed — the base class automatically
   wires up stale entity removal when the source report inherits from
   `StaleEntityRemovalSourceReport` and the config has `stateful_ingestion` enabled.

```python
from datahub.ingestion.source.state.stateful_ingestion_base import StatefulIngestionSourceBase

class MySource(StatefulIngestionSourceBase):
    def __init__(self, config: MySourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)

        self.config = config
        self.report = MySourceReport()

        # other initialization code here

    # other methods here — no get_workunit_processors() needed
```

#### Advanced: Excluding processors

If your source is architecturally incompatible with certain processors (e.g. due to
parallel processing), override `get_excluded_workunit_processors()`:

```python
from datahub.ingestion.workunit_processors.auto_status_aspect import AutoStatusAspectProcessor
from datahub.ingestion.workunit_processors.auto_browse_path_v2 import AutoBrowsePathV2Processor

def get_excluded_workunit_processors(self) -> List[str]:
    # These processors are incompatible with parallel scraping
    return [AutoStatusAspectProcessor.NAME, AutoBrowsePathV2Processor.NAME]
```

#### Advanced: Restricting to a specific processor set

Utility or cleanup sources that should use only a small set of processors override
`get_allowed_workunit_processors()`:

```python
from datahub.ingestion.workunit_processors.auto_workunits_reporter import AutoWorkunitsReporterProcessor
from datahub.ingestion.workunit_processors.stale_entity_removal import StaleEntityRemovalProcessor

def get_allowed_workunit_processors(self) -> List[str]:
    return [AutoWorkunitsReporterProcessor.NAME, StaleEntityRemovalProcessor.NAME]
```

#### Advanced: Custom checkpoint state type

If your source uses a custom checkpoint state class, override `get_stale_entity_state_type()`:

```python
def get_stale_entity_state_type(self):
    return MyCustomCheckpointState
```

#### Advanced: Keeping entities the run did not emit

Stale removal soft-deletes every entity the last run had and this run did not emit. If your source
knows that some of those still exist, for example because an incremental run skipped what had not
changed, yield a control work unit in the same stream as the metadata:

| Yield                             | When you know                                       | What is kept                                            |
| --------------------------------- | --------------------------------------------------- | ------------------------------------------------------- |
| `StaleRemovalKeepPrevious(where)` | which parts you skipped, but not the URNs in them   | the last run's URNs for which `where(urn)` returns true |
| `StaleRemovalForceKeep(urns)`     | the exact URNs, even ones the last run did not have | those URNs                                              |

```python
from datahub.ingestion.api.control_workunit import StaleRemovalKeepPrevious
from datahub.ingestion.api.source_protocols import SourceWorkUnitIterable

def get_workunits_internal(self) -> SourceWorkUnitIterable:
    self.unchanged_projects: Set[str] = set()
    # Yield it first, so that no early return can skip it. It is called once the
    # stream has ended, when `unchanged_projects` is complete.
    yield StaleRemovalKeepPrevious(where=self._is_unchanged, reason="project unchanged")

    for project in self.projects():
        if self.changed_since_last_run(project):
            yield from self.emit_project(project)
        else:
            self.unchanged_projects.add(project.id)

def _is_unchanged(self, urn: str) -> bool:
    # A container URN is a hash, and a tag or glossary term belongs to no project.
    # Keep what you can't place: once soft-deleted, a tag isn't restored by a later run.
    project = project_of(urn)
    return project is None or project in self.unchanged_projects
```

- Kept entities count as present for `fail_safe_threshold`. The report counts what
  `StaleRemovalKeepPrevious` selected in `stale_removal_kept_entities`, what `StaleRemovalForceKeep`
  named in `stale_removal_force_kept`, and both by `reason` in `stale_removal_keep_reasons`. Give a reason, so a user can see why nothing was removed.
- If `where` raises, the run fails and nothing is soft-deleted.
- `where` also gets URNs that don't say what they belong to, such as containers, and the tags and
  glossary terms your metadata refers to, which the framework adds unless your source turns that off. Return true for those, as above,
  unless you know they are gone. The cost is that a removed project's container stays until a run
  in which no keep selects it.
- `where` gets URNs as they were stored. With `convert_urns_to_lowercase` in the recipe, dataset URNs
  are lowercase. `StaleRemovalForceKeep` is lowercased for you.
- If everything can be unchanged, so that a run emits nothing, use `StaleRemovalKeepPrevious`, even if
  you know the URNs. A run that emits nothing and only yields `StaleRemovalForceKeep` fails, because
  that doesn't show that the source was read.
- `StaleRemovalForceKeep` makes your source track the entity: once you stop naming it, it is
  soft-deleted. Don't name entities that another source or a user created.
- `StaleRemovalKeepPrevious` needs a last run to select from. Without one, for example after a state reset, do a full
  run, or the parts you skip are never cleaned up.
- Yield keeps from `get_workunits_internal()`, not while profiling: stale removal has already run by
  then, so the entities are soft-deleted before the run reports the lost keep.
- `where` runs after the loop that created it. To make one keep per item, bind the item with
  `functools.partial`, not a lambda.
- You don't need to check whether stateful ingestion is on: without it, keeps are dropped.
- If you run another source inside yours through its `get_workunits_internal()`, pass everything it
  yields on. Its control work units have no URN, so check for `MetadataWorkUnit` before you call
  `get_urn()`. Don't wrap it through `get_workunits()`: with its own stale removal off, that drops
  its keeps.
- An inner source reports failures in its own report, which your stale removal doesn't read. Copy
  them into yours before your stream ends, or a failed listing inside it deletes entities.

## Adding Redundant Run Elimination to a Source

This use-case applies to the sources that drive ingestion by querying logs over a specified duration via the config(such
as snowflake usage, bigquery usage etc.). It typically involves expensive and long-running queries. To add redundant
run elimination to a new source to prevent the expensive reruns for the same time range(potentially due to a user
error or a scheduler malfunction), the following steps
are required.

1. Update the `SourceConfig`
2. Update the `SourceReport`
3. Modify the `Source` to
   1. Instantiate the RedundantRunSkipHandler object.
   2. Check if the current run should be skipped.
   3. Update the state for the current run(start & end times).

The [datahub.ingestion.source.state.redundant_run_skip_handler](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/redundant_run_skip_handler.py)
modules provides the supporting infrastructure required for all the steps described above.

NOTE: The handler currently uses a simple state,
the [BaseUsageCheckpointState](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/usage_common_state.py),
across all sources it supports (unlike the StaleEntityRemovalHandler).

### 1. Modifying the SourceConfig

The `SourceConfig` must inherit from the [StatefulRedundantRunSkipConfig](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/redundant_run_skip_handler.py#L23) class.

Examples:

1. Snowflake Usage

```python
from datahub.ingestion.source.state.redundant_run_skip_handler import (
    StatefulRedundantRunSkipConfig,
)
class SnowflakeStatefulIngestionConfig(StatefulRedundantRunSkipConfig):
    pass
```

### 2. Modifying the SourceReport

The `SourceReport` must inherit from the [StatefulIngestionReport](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/stateful_ingestion_base.py#L102) class.
Examples:

1. Snowflake Usage

```python
@dataclass
class SnowflakeUsageReport(BaseSnowflakeReport, StatefulIngestionReport):
    # <members specific to snowflake usage report>
```

### 3. Modifying the Source

The source must inherit from `StatefulIngestionSourceBase`.

#### 3.1 Instantiate RedundantRunSkipHandler in the `__init__` method of the source.

The source should instantiate an instance of the `RedundantRunSkipHandler` in its `__init__` method.
Examples:
Snowflake Usage

```python
from datahub.ingestion.source.state.redundant_run_skip_handler import (
    RedundantRunSkipHandler,
)
class SnowflakeUsageSource(StatefulIngestionSourceBase):

    def __init__(self, config: SnowflakeUsageConfig, ctx: PipelineContext):
        super(SnowflakeUsageSource, self).__init__(config, ctx)
        self.config: SnowflakeUsageConfig = config
        self.report: SnowflakeUsageReport = SnowflakeUsageReport()
        # Create and register the stateful ingestion use-case handlers.
        self.redundant_run_skip_handler = RedundantRunSkipHandler(
            source=self,
            config=self.config,
            pipeline_name=self.ctx.pipeline_name,
            run_id=self.ctx.run_id,
        )
```

#### 3.2 Checking if the current run should be skipped.

The sources can query if the current run should be skipped using `should_skip_this_run` method of `RedundantRunSkipHandler`. This should done from the `get_workunits` method, before doing any other work.

Example code:

```python
def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        # Skip a redundant run
        if self.redundant_run_skip_handler.should_skip_this_run(
            cur_start_time_millis=datetime_to_ts_millis(self.config.start_time)
        ):
            return
        # Generate the workunits.
```

#### 3.3 Updating the state for the current run.

The source should use the `update_state` method of `RedundantRunSkipHandler` to update the current run's state if the run has not been skipped. This step can be performed in the `get_workunits` if the run has not been skipped.

Example code:

```python
    def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        # Skip a redundant run
        if self.redundant_run_skip_handler.should_skip_this_run(
            cur_start_time_millis=self.config.start_time
        ):
            return

        # Generate the workunits.
        # <code for generating the workunits>
        # Update checkpoint state for this run.
        self.redundant_run_skip_handler.update_state(
            start_time_millis=self.config.start_time,
            end_time_millis=self.config.end_time,
        )
```
