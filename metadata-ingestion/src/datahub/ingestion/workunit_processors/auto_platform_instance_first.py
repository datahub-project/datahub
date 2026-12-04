from collections import OrderedDict
from dataclasses import dataclass
from typing import Iterable, List

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import (
    WorkunitProcessor,
    WorkunitProcessorContext,
    WorkunitProcessorReport,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    MetadataChangeEventClass,
)
from datahub.utilities.urns.urn import guess_entity_type

_DATA_PLATFORM_INSTANCE = "dataPlatformInstance"

# Entity types held until their dataPlatformInstance arrives. Instance-scoped
# policies read only the stored dataPlatformInstance (GMS doesn't parse the URN),
# so any entity type can be locked out when its instance arrives in a later
# request. Datasets, charts, dashboards, data flows and data jobs are not held:
# they are most of every run and carry large aspects such as schemas, so holding
# them would buffer most of the stream. They are not covered by this processor.
_INSTANCE_FROM_ASPECT_ENTITY_TYPES = frozenset(
    {
        "container",
        "mlModel",
        "mlModelGroup",
        "dataProcessInstance",
        "query",
        "assertion",
        "platformResource",
    }
)

# Bounds memory when an entity's dataPlatformInstance never arrives. Threaded
# sources interleave entities across a backpressure queue of a few hundred
# workunits, so an entity's instance normally arrives well within this window.
_MAX_HELD_WORKUNITS = 1000

# Every in-repo emitter that writes the instance writes it within an entity's
# first 6 workunits (gen_containers 3-4, DataProcessInstance.generate_mcp 3,
# vertexai experiment runs up to 6). Entities that never get one, such as dbt
# model-run DataProcessInstances, are released at this point instead of waiting
# for _MAX_HELD_WORKUNITS.
# ponytail: fixed limit; an emitter that writes the instance later than its
# 6th workunit loses the reordering, so raise this if one appears.
_MAX_HELD_PER_ENTITY = 6

# Bounds the URNs remembered as released. When a URN is dropped from it, the
# entity's later workunits are held again and can be delayed until a release
# point (at worst the end of the stream); its instance still comes first.
_MAX_RELEASED_URNS = 10_000


def _is_platform_instance(wu: MetadataWorkUnit) -> bool:
    if isinstance(wu.metadata, MetadataChangeEventClass):
        # An MCE writes all its aspects in one request, so one that carries the
        # instance creates the entity with it.
        return wu.get_aspect_of_type(DataPlatformInstanceClass) is not None
    return wu.metadata.aspectName == _DATA_PLATFORM_INSTANCE


@dataclass
class AutoPlatformInstanceFirstProcessorReport(WorkunitProcessorReport):
    """Report for AutoPlatformInstanceFirstProcessor metrics."""

    num_reordered: int = 0  # Entities whose dataPlatformInstance was moved up
    # Instances that arrived after their entity was released without one, so the
    # entity was written first. Expected to stay 0: if not, an emitter writes the
    # instance later than _MAX_HELD_PER_ENTITY allows. Best effort: an entity
    # dropped from the bounded released set is not counted.
    num_instance_after_release: int = 0


class AutoPlatformInstanceFirstProcessor(
    WorkunitProcessor[AutoPlatformInstanceFirstProcessorReport]
):
    """Emit an entity's dataPlatformInstance before its other aspects.

    Policies scoped by platform instance read only the stored
    dataPlatformInstance. If another aspect creates the entity first, a token
    that may create entities but only edit one instance is then denied the
    dataPlatformInstance write itself, and every write after it. Only the entity
    types in _INSTANCE_FROM_ASPECT_ENTITY_TYPES are covered; see there.

    Enabled only when the source config sets a platform instance. For the entity
    types above, an entity's workunits are held until its
    dataPlatformInstance arrives and are emitted right after it; later workunits
    for the entity pass through. Holding is per URN, so it also works when a
    threaded source interleaves entities. An entity whose instance hasn't arrived
    is released in its original order once it has _MAX_HELD_PER_ENTITY held
    workunits, once more than _MAX_HELD_WORKUNITS workunits are held in all
    (oldest entity first), or at the end of the stream.

    If the run stops early (sink failure, interrupt), the workunits still held
    are never emitted: a generator can't reliably flush when it is closed.

    An MCE that carries the instance is emitted ahead of the entity's held
    workunits. If one of those writes an aspect the MCE also carries, the held
    (earlier) value is the one stored. No in-repo source emits MCEs for these
    entity types.
    """

    @classmethod
    def should_enable(cls, ctx: WorkunitProcessorContext) -> bool:
        # Without a platform instance there is nothing for an instance-scoped
        # policy to match, so the stream is left exactly as the source emits it.
        return bool(
            getattr(ctx.source_config, "platform_instance", None)
            or getattr(ctx.source_config, "include_data_platform_instance", False)
        )

    def process(self, stream: Iterable[MetadataWorkUnit]) -> Iterable[MetadataWorkUnit]:
        held: "OrderedDict[str, List[MetadataWorkUnit]]" = OrderedDict()
        num_held = 0
        # URN -> whether it was released without its instance
        released: "OrderedDict[str, bool]" = OrderedDict()

        def mark_released(urn: str, without_instance: bool) -> None:
            released[urn] = without_instance
            if len(released) > _MAX_RELEASED_URNS:
                released.popitem(last=False)

        for wu in stream:
            urn = wu.get_urn()
            if urn in held:
                if _is_platform_instance(wu):
                    pending = held.pop(urn)
                    num_held -= len(pending)
                    mark_released(urn, without_instance=False)
                    self.report.num_reordered += 1
                    yield wu
                    yield from pending
                else:
                    held[urn].append(wu)
                    num_held += 1
                    if len(held[urn]) >= _MAX_HELD_PER_ENTITY:
                        pending = held.pop(urn)
                        num_held -= len(pending)
                        mark_released(urn, without_instance=True)
                        yield from pending
            elif urn in released:
                if released[urn] and _is_platform_instance(wu):
                    self.report.num_instance_after_release += 1
                    released[urn] = False
                yield wu
            elif guess_entity_type(urn) not in _INSTANCE_FROM_ASPECT_ENTITY_TYPES:
                yield wu
            elif _is_platform_instance(wu):
                mark_released(urn, without_instance=False)
                yield wu
            else:
                held[urn] = [wu]
                num_held += 1

            while num_held > _MAX_HELD_WORKUNITS:
                oldest, pending = held.popitem(last=False)
                num_held -= len(pending)
                mark_released(oldest, without_instance=True)
                yield from pending

        for pending in held.values():
            yield from pending
