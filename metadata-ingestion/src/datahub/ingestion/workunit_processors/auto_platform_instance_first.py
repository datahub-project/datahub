from collections import OrderedDict
from dataclasses import dataclass
from typing import Iterable, List, Set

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

# Entity types whose URN does not carry the platform instance, so policies scoped
# by instance can only match their stored dataPlatformInstance. Types whose URN
# carries it (datasets, charts, dashboards, ...) are matched by URN from their first
# write and pass through untouched; their aspects can also be large.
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


class AutoPlatformInstanceFirstProcessor(
    WorkunitProcessor[AutoPlatformInstanceFirstProcessorReport]
):
    """Emit an entity's dataPlatformInstance before its other aspects.

    Policies scoped by platform instance read the stored dataPlatformInstance,
    and for entities whose URN carries no instance (containers, ML models, ...)
    that is the only thing they can match. If another aspect creates the entity
    first, a token that may create entities but only edit one instance is then
    denied the dataPlatformInstance write itself, and every write after it.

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
        released: Set[str] = set()

        for wu in stream:
            urn = wu.get_urn()
            if urn in held:
                if _is_platform_instance(wu):
                    pending = held.pop(urn)
                    num_held -= len(pending)
                    released.add(urn)
                    self.report.num_reordered += 1
                    yield wu
                    yield from pending
                else:
                    held[urn].append(wu)
                    num_held += 1
                    if len(held[urn]) >= _MAX_HELD_PER_ENTITY:
                        pending = held.pop(urn)
                        num_held -= len(pending)
                        released.add(urn)
                        yield from pending
            elif (
                urn in released
                or guess_entity_type(urn) not in _INSTANCE_FROM_ASPECT_ENTITY_TYPES
            ):
                yield wu
            elif _is_platform_instance(wu):
                released.add(urn)
                yield wu
            else:
                held[urn] = [wu]
                num_held += 1

            while num_held > _MAX_HELD_WORKUNITS:
                oldest, pending = held.popitem(last=False)
                num_held -= len(pending)
                released.add(oldest)
                yield from pending

        for pending in held.values():
            yield from pending
