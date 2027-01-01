import logging
from dataclasses import dataclass
from typing import List, Optional, Tuple
from urllib.parse import urlparse

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.ingestion.source.aws.s3_util import (
    is_s3_uri,
    make_s3_urn_for_lineage,
    strip_s3_prefix,
)
from datahub.ingestion.source.azure.abs_utils import is_abs_uri, make_abs_urn
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.gcs.gcs_utils import GCS_PREFIX
from datahub.utilities.str_enum import StrEnum

logger: logging.Logger = logging.getLogger(__name__)

# Snowflake-style cloud prefixes that diverge from the canonical schemes used
# elsewhere in DataHub (``https://...blob.core.windows.net`` for ABS, ``gs://`` for GCS).
_AZURE_SNOWFLAKE_PREFIX = "azure://"
_GCS_SNOWFLAKE_PREFIX = "gcs://"


class PathSpecsConfigMixin(ConfigModel):
    path_specs: List[PathSpec] = Field(
        description="List of PathSpec. See [below](#path-spec) the details about PathSpec"
    )


class PathMode(StrEnum):
    """How a path is interpreted by :meth:`DataLakeLineageProviderConfig.get_path`."""

    FILE = "file"
    DIRECTORY = "directory"


S3PathMode = PathMode


class LineageUrnOutcome(StrEnum):
    """How :meth:`DataLakeLineageProviderConfig.resolve_urn_for_lineage` arrived at its URN."""

    FOLDED = "folded"
    """A path spec claimed the path and folded it to its ``{table}`` boundary."""
    RAW = "raw"
    """No path spec matched: the path itself (directory mode) or, with ``strip_urls``,
    its parent (file mode) was used as is."""
    DENIED = "denied"
    """A path spec's ``exclude`` or ``tables_filter_pattern`` rejected the path."""
    UNMATCHED = "unmatched"
    """No path spec matched and ``ignore_non_path_spec_path`` dropped the path."""
    EMPTY = "empty"
    """The URL has no object path behind its scheme (for example a bare ``s3://``)."""
    UNSUPPORTED = "unsupported"
    """The URL scheme or host cannot be mapped to a data lake platform."""


@dataclass(frozen=True)
class LineageUrnResolution:
    urn: Optional[str]
    outcome: LineageUrnOutcome


class DataLakeLineageProviderConfig(ConfigModel):
    """
    Unified data lake lineage config. Applies ``path_specs`` to fold a path up to
    its ``{table}`` boundary and dispatches URN generation by scheme
    (``s3://``, ``gcs://``, Azure HTTPS / ``azure://``).
    """

    path_specs: List[PathSpec] = Field(
        default=[],
        description="List of PathSpec. See below the details about PathSpec",
    )

    strip_urls: bool = Field(
        default=True,
        description="When no path_spec matches, fall back to stripping the last "
        "segment from the path. Applies to file-path lineage only (e.g. Redshift "
        "COPY/UNLOAD); it has no effect when resolving directory locations such as "
        "Snowflake external stages.",
    )

    ignore_non_path_spec_path: bool = Field(
        default=False,
        description="Ignore paths that do not match any path_spec. Only applies if path_specs are configured.",
    )

    # TODO: get_path / get_urn_for_lineage make this ConfigModel a service as well
    # as a value object. Move them to free functions (e.g. data_lake_common/
    # lineage_utils.py) in a follow-up so the config stays a plain data holder.
    def get_path(self, path: str, mode: PathMode = PathMode.FILE) -> Optional[str]:
        return self.resolve_path(path, mode=mode)[0]

    def resolve_path(
        self, path: str, mode: PathMode = PathMode.FILE
    ) -> Tuple[Optional[str], LineageUrnOutcome]:
        if mode is PathMode.DIRECTORY:
            return self._get_dir_path(path)
        return self._get_file_path(path)

    def _get_file_path(self, path: str) -> Tuple[Optional[str], LineageUrnOutcome]:
        for path_spec in self.path_specs:
            if path_spec.allowed(path):
                _, table_path = path_spec.extract_table_name_and_path(path)
                return table_path, LineageUrnOutcome.FOLDED

        if self._drop_unmatched(path):
            return None, LineageUrnOutcome.UNMATCHED

        if self.strip_urls and "/" in urlparse(path).path:
            return path.rsplit("/", 1)[0], LineageUrnOutcome.RAW
        return path, LineageUrnOutcome.RAW

    def _get_dir_path(self, path: str) -> Tuple[Optional[str], LineageUrnOutcome]:
        # First matching spec wins, as in file mode.
        denied = False
        for path_spec in self.path_specs:
            result = path_spec.fold_dir_to_table(path)
            if result.table_path is not None:
                return result.table_path, LineageUrnOutcome.FOLDED
            denied = denied or result.denied

        if denied:
            # An `exclude` / `tables_filter_pattern` rejection must never reach the
            # raw-path fallback below, which would emit lineage for the very prefix
            # the user filtered out — and unfolded, so it would not even match the
            # lake source's URN. A *different* spec is still allowed to claim the
            # prefix above, mirroring how `allowed()` lets a later spec claim a file
            # an earlier spec excluded.
            logger.debug(
                f"Skipping path {path}: excluded or filtered out by a path spec."
            )
            return None, LineageUrnOutcome.DENIED

        if self._drop_unmatched(path):
            return None, LineageUrnOutcome.UNMATCHED

        # Match fold_dir_to_table's trailing-slash normalization so the fallback
        # URN aligns with the folded one. `strip_urls` is a file-mode fallback and
        # is deliberately not consulted here.
        return path.rstrip("/"), LineageUrnOutcome.RAW

    def _drop_unmatched(self, path: str) -> bool:
        if self.ignore_non_path_spec_path and self.path_specs:
            logger.debug(f"Skipping path {path} as it does not match any path spec.")
            return True
        return False

    def get_urn_for_lineage(
        self, url: str, env: str, mode: PathMode = PathMode.FILE
    ) -> Optional[str]:
        return self.resolve_urn_for_lineage(url, env, mode=mode).urn

    def resolve_urn_for_lineage(
        self,
        url: str,
        env: str,
        mode: PathMode = PathMode.FILE,
        *,
        platform_instance: Optional[str] = None,
    ) -> LineageUrnResolution:
        """The dataset URN for ``url`` and how it was arrived at.

        ``platform_instance`` is stamped on S3 URNs only, so they match datasets the
        S3 source ingested with that instance; GCS and ABS URNs never carry one.
        """
        if is_s3_uri(url):
            # Hadoop's s3a:// and s3n:// are the same objects as s3://. Path specs (and
            # the S3 source) are written with s3://, and the URN drops the scheme.
            url = f"s3://{strip_s3_prefix(url)}"

        # A scheme with no bucket/key behind it would build a URN with an empty
        # dataset name, which the URN builders either emit malformed or reject.
        if "://" not in url or not url.split("://", 1)[1].strip("/"):
            logger.debug(f"No object path to build a lineage URN from: {url}")
            return LineageUrnResolution(None, LineageUrnOutcome.EMPTY)

        path, outcome = self.resolve_path(url, mode=mode)
        if path is None:
            return LineageUrnResolution(None, outcome)

        urn = self._make_urn(path, env, platform_instance)
        if urn is None:
            return LineageUrnResolution(None, LineageUrnOutcome.UNSUPPORTED)
        return LineageUrnResolution(urn, outcome)

    def _make_urn(
        self, path: str, env: str, platform_instance: Optional[str]
    ) -> Optional[str]:
        if is_s3_uri(path):
            return make_s3_urn_for_lineage(
                path, env, platform_instance=platform_instance
            )
        gcs_prefix = next(
            (p for p in (_GCS_SNOWFLAKE_PREFIX, GCS_PREFIX) if path.startswith(p)),
            None,
        )
        if gcs_prefix is not None:
            return make_dataset_urn_with_platform_instance(
                platform="gcs",
                name=path[len(gcs_prefix) :].rstrip("/"),
                env=env,
                platform_instance=None,
            )
        if path.startswith(_AZURE_SNOWFLAKE_PREFIX):
            # Only the blob-host form is buildable; make_abs_urn raises on anything
            # else (e.g. ADLS Gen2's `dfs.core.windows.net`), so check before calling.
            abs_url = path.replace(_AZURE_SNOWFLAKE_PREFIX, "https://", 1)
            if not is_abs_uri(abs_url):
                logger.debug(f"Unsupported Azure host for lineage: {path}")
                return None
            return make_abs_urn(abs_url, env)
        if is_abs_uri(path):
            return make_abs_urn(path, env)
        logger.debug(f"Unsupported URL scheme for lineage: {path}")
        return None


# TODO: remove this alias once every source that exposes s3_lineage_config (e.g. Redshift) takes the data-lake config directly.
class S3LineageProviderConfig(DataLakeLineageProviderConfig):
    """Alias of :class:`DataLakeLineageProviderConfig` kept for back-compat with sources (e.g. Redshift) that exposed ``s3_lineage_config``."""


# TODO: remove this alias once every source that exposes s3_lineage_config (e.g. Redshift) takes the data-lake config directly.
class S3DatasetLineageProviderConfigBase(ConfigModel):
    """Groups all s3 lineage config under a single ``s3_lineage_config`` property."""

    s3_lineage_config: S3LineageProviderConfig = Field(
        default=S3LineageProviderConfig(),
        description="Common config for S3 lineage generation",
    )


class DataLakeLineageProviderConfigBase(ConfigModel):
    """Groups all data lake lineage config under a single ``datalake_lineage_config`` property."""

    datalake_lineage_config: DataLakeLineageProviderConfig = Field(
        default=DataLakeLineageProviderConfig(),
        description="Common config for data lake lineage generation (S3, GCS, ABS).",
    )
