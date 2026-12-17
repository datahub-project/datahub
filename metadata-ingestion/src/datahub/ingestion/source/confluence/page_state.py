import logging
from collections import defaultdict
from typing import Callable, Dict, List, Optional, Set

from pydantic import Field

from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)

logger = logging.getLogger(__name__)

# Content id -> parent content id, None when directly under the space.
ParentById = Dict[str, Optional[str]]


class ConfluencePageCheckpointState(CheckpointStateBase):
    # Space key -> the pages and folders listed in it. Pages whose space is
    # unknown are under "".
    spaces: Dict[str, ParentById] = Field(default_factory=dict)


class ConfluencePageState(
    StatefulIngestionUsecaseHandlerBase[ConfluencePageCheckpointState]
):
    """Remembers which space and parent each listed page and folder has, so a
    run that cannot list a space or a page's children can keep what was
    ingested there before instead of failing the whole run.

    Document URNs carry only the content id, so the stale-removal checkpoint
    alone cannot tell which space or subtree a URN belongs to.
    """

    def __init__(
        self,
        state_provider: StateProviderWrapper,
        stateful_config: Optional[StatefulStaleMetadataRemovalConfig],
        platform: str,
        pipeline_name: Optional[str],
        run_id: str,
        document_urn: Callable[[str], str],
    ) -> None:
        self.state_provider = state_provider
        self.pipeline_name = pipeline_name
        self.run_id = run_id
        self.document_urn = document_urn
        self._enabled = bool(
            state_provider.is_stateful_ingestion_configured()
            and stateful_config is not None
            and stateful_config.remove_stale_metadata
        )
        self._job_id = JobId(f"{platform}_page_spaces")
        self._last: Optional[Dict[str, ParentById]] = None
        self._last_loaded = False
        self._listed: Set[str] = set()
        self._kept: Set[str] = set()
        self._kept_part = False
        state_provider.register_stateful_ingestion_usecase_handler(self)

    @property
    def job_id(self) -> JobId:
        return self._job_id

    def is_checkpointing_enabled(self) -> bool:
        return self._enabled

    def create_checkpoint(self) -> Optional[Checkpoint[ConfluencePageCheckpointState]]:
        stateful = self.state_provider.stateful_ingestion_config
        if not self._enabled or (stateful is not None and stateful.ignore_new_state):
            return None
        assert self.pipeline_name is not None
        return Checkpoint(
            job_name=self.job_id,
            pipeline_name=self.pipeline_name,
            run_id=self.run_id,
            state=ConfluencePageCheckpointState(),
        )

    def record(self, space_key: str, content_id: str, parent_id: Optional[str]) -> None:
        self._listed.add(content_id)
        current = self._current()
        if current is not None:
            current.setdefault(space_key, {})[content_id] = parent_id

    def keep_space(self, space_key: str) -> bool:
        """Keeps the documents the last run listed in the space, and carries
        their record into this run's checkpoint. False when there is no trusted
        record of the space, so the caller must fail the run instead."""
        last = self._trusted_last()
        if last is None or space_key not in last:
            return False
        listed = last[space_key]
        self._keep(f"pages of space {space_key}", list(listed))
        for content_id, parent_id in listed.items():
            self._carry(space_key, content_id, parent_id)
        return True

    def keep_subtree(self, root_id: str, include_root: bool) -> bool:
        """Keeps the documents the last run listed under `root_id`, and the root
        itself with `include_root`. False when the last run did not record the
        root, so the caller must fail the run instead."""
        last = self._trusted_last()
        if last is None:
            return False
        space_of: Dict[str, str] = {}
        children: Dict[str, List[str]] = defaultdict(list)
        for space_key, listed in last.items():
            for content_id, parent_id in listed.items():
                space_of[content_id] = space_key
                if parent_id is not None:
                    children[parent_id].append(content_id)
        if root_id not in space_of:
            return False

        kept: List[str] = [root_id] if include_root else []
        seen: Set[str] = {root_id}
        stack = list(children[root_id])
        while stack:
            content_id = stack.pop()
            if content_id in seen:
                continue
            seen.add(content_id)
            kept.append(content_id)
            stack.extend(children[content_id])

        self._keep(f"pages under page {root_id}", kept)
        for content_id in kept:
            space_key = space_of[content_id]
            self._carry(space_key, content_id, last[space_key][content_id])
        return True

    def unaccounted_pages(self) -> List[str]:
        """Once a part of this run was kept, the pages the last run recorded
        that this run neither listed nor kept, and that stale removal could
        soft-delete. A page that moved into the kept part is among them, and is
        only gone if it no longer exists."""
        last = self._trusted_last()
        if not self._kept_part or last is None:
            return []
        previous = self.state_provider.previous_stale_urns()
        return sorted(
            content_id
            for listed in last.values()
            for content_id in listed
            if content_id not in self._listed
            and content_id not in self._kept
            and (previous is None or self.document_urn(content_id) in previous)
        )

    def keep_moved(self, content_ids: List[str]) -> None:
        """Keeps pages that still exist but were not read where they are now.
        They are kept, not marked present: this run did not read them."""
        last = self._trusted_last()
        if not content_ids or last is None:
            return
        self._keep("pages moved into a part that failed to list", content_ids)
        for space_key, listed in last.items():
            for content_id in content_ids:
                if content_id in listed:
                    self._carry(space_key, content_id, listed[content_id])

    def is_too_large(self) -> bool:
        """Whether this run's record is over the state size limit, in which
        case it is not saved and the next run has no record to keep from."""
        stateful = self.state_provider.stateful_ingestion_config
        checkpoint = (
            self.state_provider.get_current_checkpoint(self.job_id)
            if self._enabled
            else None
        )
        if checkpoint is None or stateful is None:
            return False
        try:
            checkpoint.state.to_bytes(
                max_allowed_state_size=stateful.max_checkpoint_state_size
            )
        except ValueError:
            return True
        return False

    def _keep(self, scope: str, content_ids: List[str]) -> None:
        self._kept_part = True
        self._kept.update(content_ids)
        self.state_provider.keep_from_stale_removal(
            scope, urns=[self.document_urn(content_id) for content_id in content_ids]
        )

    def _carry(self, space_key: str, content_id: str, parent_id: Optional[str]) -> None:
        # What this run listed wins over the last run's record.
        current = self._current()
        if current is not None:
            current.setdefault(space_key, {}).setdefault(content_id, parent_id)

    def _current(self) -> Optional[Dict[str, ParentById]]:
        if not self._enabled:
            return None
        checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        if checkpoint is None:
            return None
        assert isinstance(checkpoint.state, ConfluencePageCheckpointState)
        return checkpoint.state.spaces

    def _trusted_last(self) -> Optional[Dict[str, ParentById]]:
        """The last run's record, only when it was written by the same run as
        the stale-removal checkpoint: one that is older or newer may not match
        the URNs stale removal would soft-delete."""
        if not self._enabled:
            return None
        if not self._last_loaded:
            self._last_loaded = True
            try:
                last = self.state_provider.get_last_checkpoint(
                    self.job_id, ConfluencePageCheckpointState
                )
                stale_job_id = self.state_provider.stale_removal_job_id()
                stale = (
                    self.state_provider.get_last_checkpoint(
                        stale_job_id, GenericCheckpointState
                    )
                    if stale_job_id is not None
                    else None
                )
            except Exception as e:
                # Without a record, a part that cannot be read fails the run,
                # as it did before pages were recorded.
                logger.warning(f"Could not read the last Confluence page record: {e}")
                return None
            if last is not None and stale is not None and last.run_id == stale.run_id:
                self._last = last.state.spaces
        return self._last
