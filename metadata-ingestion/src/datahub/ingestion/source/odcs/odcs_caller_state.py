"""What a pipeline that keeps its own checkpoint exchanges with the odcs source:
see `ODCSSource.use_caller_state` and `ODCSSource.caller_result`."""

from typing import List

from pydantic import BaseModel, ConfigDict

from datahub.ingestion.source.odcs.odcs_term_state import TermTarget


class ODCSCallerState(BaseModel):
    """What the pipeline saved from its last run of the source. Neither list has
    a default: one left out by mistake would never be cleaned up."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    # Every dataset, assertion and data contract urn the run wrote or kept, and
    # none that another source wrote: the source soft-deletes contracts in here
    # that it replaces.
    urns: List[str]
    # The run's `ODCSCallerRunResult.written_targets`.
    written_targets: List[TermTarget]


class ODCSCallerRunResult(BaseModel):
    """What the pipeline needs to know about a run that the workunits don't say."""

    model_config = ConfigDict(frozen=True)

    # Urns the run left in place without writing them, such as a data contract
    # whose table couldn't be checked, or everything the previous run wrote when
    # part of this one couldn't be read. Not stale, and saved for the next run.
    kept_urns: List[str]
    # The entities that carry a contract's glossary terms, description or AI
    # context after the run.
    written_targets: List[TermTarget]
    # Whether the last workunit was taken from the source and no failure was
    # reported. Unless it is, nothing is stale, and both lists are added to what
    # was saved before rather than replacing it: the source works ahead of the
    # workunits taken. A source that runs this one inside its own must also have
    # emitted them all.
    complete: bool
