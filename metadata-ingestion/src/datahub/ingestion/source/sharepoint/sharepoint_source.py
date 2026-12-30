import importlib
import importlib.util
import io
import logging
import re
import shutil
import time
from collections import deque
from html import unescape
from typing import Deque, FrozenSet, Iterable, List, Optional, Set

from unstructured.file_utils.model import FileType  # type: ignore[import]
from unstructured.partition.auto import partition  # type: ignore[import]
from unstructured.partition.common import (  # type: ignore[import]
    UnsupportedFileFormatError,
)

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import add_dataset_to_container
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.embeddings import ServerEmbeddingRunError
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
)
from datahub.ingestion.source.data_lake_common.data_lake_utils import ContainerWUCreator
from datahub.ingestion.source.sharepoint.sharepoint_client import (
    SharePointClient,
    SharePointClientError,
    SharePointDrive,
    SharePointFileTooLargeError,
    SharePointItem,
    SharePointPage,
    SharePointSite,
)
from datahub.ingestion.source.sharepoint.sharepoint_config import SharePointSourceConfig
from datahub.ingestion.source.sharepoint.sharepoint_report import SharePointSourceReport
from datahub.ingestion.source.sharepoint.sharepoint_schema import (
    SCHEMA_INFERRABLE_EXTENSIONS,
    infer_schema,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.unstructured.chunking_config import (
    DataHubConnectionConfig,
    DocumentChunkingSourceConfig,
)
from datahub.ingestion.source.unstructured.chunking_source import DocumentChunkingSource
from datahub.ingestion.source.unstructured.document_builder import (
    DocumentEntityBuilder,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaMetadata
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DocumentStateClass,
    OperationClass,
    OperationTypeClass,
    OtherSchemaClass,
    _Aspect,
)
from datahub.sdk.document import Document

logger = logging.getLogger(__name__)


_HTML_TAG_RE = re.compile(r"<[^>]+>")

_SITE_DISCOVERY_FAILED_TITLE = "SharePoint sites could not be listed"
_SITE_DISCOVERY_FAILED_MESSAGE = (
    "The Graph site listing failed, so sites after the failure were not read and "
    "nothing is removed as stale. Check that the app has Sites.Read.All, or list "
    "the sites in site_paths."
)

_SUBSITES_UNLISTED_TITLE = "SharePoint subsites could not be listed"
_SUBSITES_UNLISTED_MESSAGE = (
    "The subsites of a site could not be listed, so they were not read and "
    "nothing is removed as stale. Other sites are still read."
)
_PERSONAL_SITE_PREFIX = "/personal/"
_SITE_UNREADABLE_TITLE = "Configured SharePoint site could not be read"
_SITE_UNREADABLE_MESSAGE = (
    "A site in site_paths could not be read. Check the path and that the app has "
    "access to it (with Sites.Selected, grant it on that site)."
)

# unstructured converts these legacy formats with LibreOffice before parsing them.
_LIBREOFFICE_FILE_TYPES = frozenset(["doc", "ppt"])
_LIBREOFFICE_COMMAND = "soffice"


class _LimitReached(Exception):
    """Stops the run at max_files or max_documents after it has been reported."""


def _strip_html(html: str) -> str:
    """Return plain text: tags removed, entities decoded, whitespace collapsed."""
    text = unescape(_HTML_TAG_RE.sub(" ", html))
    return " ".join(text.split())


def _has_parser(extension: str) -> bool:
    if extension in _LIBREOFFICE_FILE_TYPES and not shutil.which(_LIBREOFFICE_COMMAND):
        return False
    file_type = FileType.from_extension(f".{extension}")
    if file_type is None:
        return False
    if any(
        importlib.util.find_spec(package) is None
        for package in file_type.importable_package_dependencies
    ):
        return False
    try:
        # The packages unstructured declares for pdf leave out unstructured_inference,
        # which only importing the parser reveals.
        importlib.import_module(file_type.partitioner_module_qname)
    except Exception as exc:
        # Not only ImportError: a broken native library raises OSError, and it must
        # not stop the pages and the other file types from being read.
        logger.warning(f"The parser for '{extension}' files cannot be loaded: {exc}")
        return False
    return True


@platform_name("SharePoint")
@config_class(SharePointSourceConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.TEST_CONNECTION, "Validates Graph API credentials")
@capability(
    SourceCapability.DELETION_DETECTION, "Enabled by default via stateful ingestion"
)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(
    SourceCapability.CONTAINERS,
    "Site, Document Library, and Folder containers in data_lake mode",
)
@capability(
    SourceCapability.SCHEMA_METADATA,
    "Schema inference for CSV, TSV, JSON, Parquet, Avro, and Excel in data_lake mode",
)
class SharePointSource(StatefulIngestionSourceBase, TestableSource):
    """Ingest SharePoint Online content into DataHub.

    ## Prerequisites

    1. Register an Azure AD application in the Azure Portal.
    2. Grant it the following **application** (not delegated) Microsoft Graph
       API permissions and have an admin grant consent:
       - ``Sites.Read.All``
       - ``Files.Read.All``
       - (For document mode with pages) ``Pages.Read.All``
    3. Note the tenant ID, client ID, and either create a client secret or
       upload a certificate.

    ## Configuration Examples

    ### Data lake mode (CSV/Parquet files as Datasets)

    ```yaml
    source:
      type: sharepoint
      config:
        auth:
          tenant_id: "<tenant-id>"
          client_id: "<app-client-id>"
          client_secret: "<client-secret>"
        site:
          hostname: "myorg.sharepoint.com"
          site_pattern:
            allow: ["/sites/DataEngineering", "/sites/Analytics"]
          library_pattern:
            deny: ["^Site Assets$", "^Style Library$"]
        mode: data_lake
        file_types: [csv, parquet, xlsx]
        env: PROD
    ```

    ### Document mode (Pages and files as Documents)

    ```yaml
    source:
      type: sharepoint
      config:
        auth:
          tenant_id: "<tenant-id>"
          client_id: "<app-client-id>"
          client_secret: "<client-secret>"
        site:
          hostname: "myorg.sharepoint.com"
        mode: document
        ingest_pages: true
        ingest_files: false
        chunking:
          enabled: true
          strategy: by_title
        embedding:
          enabled: true
          provider: openai
          api_key: "${OPENAI_API_KEY}"
        stateful_ingestion:
          enabled: true
          remove_stale_metadata: true
    ```

    ### Both modes (Datasets and Documents in one pipeline)

    Use ``mode: both`` to emit Datasets for structured files and Documents for
    pages/Office files in a single pipeline run.

    ```yaml
    source:
      type: sharepoint
      config:
        auth:
          tenant_id: "<tenant-id>"
          client_id: "<app-client-id>"
          client_secret: "<client-secret>"
        site:
          hostname: "myorg.sharepoint.com"
        mode: both
        file_types: [csv, parquet, xlsx]
    ```
    """

    platform = "sharepoint"

    config: SharePointSourceConfig
    report: SharePointSourceReport

    def __init__(self, config: SharePointSourceConfig, ctx: PipelineContext) -> None:
        super().__init__(config, ctx)  # type: ignore[arg-type]
        self.config = config
        self.report = SharePointSourceReport()
        self.client = SharePointClient(auth=config.auth, hostname=config.site.hostname)
        self._sites: Optional[List[SharePointSite]] = None

        if config.uses_document():
            self.document_builder = DocumentEntityBuilder(
                config=config.document_mapping,
                source_type="sharepoint",
            )
            chunking_config = DocumentChunkingSourceConfig(
                datahub=DataHubConnectionConfig(),
                chunking=config.chunking,
                embedding=config.embedding,
                # This source enforces max_documents before each document. The
                # chunking source would raise after the Nth one, reporting a run
                # with exactly max_documents documents as capped.
                max_documents=-1,
            )
            self.chunking_source = DocumentChunkingSource(
                ctx=ctx,
                config=chunking_config,
                standalone=False,
                graph=ctx.graph,
            )
        else:
            self.document_builder = None  # type: ignore[assignment]
            self.chunking_source = None  # type: ignore[assignment]

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "SharePointSource":
        config = SharePointSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        if self.config.uses_data_lake():
            yield from self._get_data_lake_workunits()
        if self.config.uses_document():
            yield from self._get_document_workunits()

    def get_report(self) -> SharePointSourceReport:
        if self.chunking_source is not None:
            self.report.num_documents_with_embeddings = (
                self.chunking_source.report.num_documents_with_embeddings
            )
            self.report.num_embedding_failures = (
                self.chunking_source.report.num_embedding_failures
            )
            self.report.embedding_failures = (
                self.chunking_source.report.embedding_failures  # type: ignore[assignment]
            )
        return self.report

    def _iter_configured_sites(self) -> Iterable[SharePointSite]:
        for path in self.config.site.site_paths:
            try:
                yield self.client.get_site(path)
            except SharePointClientError as exc:
                # A failure, not a warning: stale-entity removal must not delete
                # what this site held because it could not be read this run.
                self.report.failure(
                    title=_SITE_UNREADABLE_TITLE,
                    message=_SITE_UNREADABLE_MESSAGE,
                    context=path,
                    exc=exc,
                )

    def _iter_discovered_sites(self) -> Iterable[SharePointSite]:
        seen: Set[str] = set()
        pending: Deque[SharePointSite] = deque()
        try:
            for site in self.client.list_sites():
                if site.id not in seen:
                    seen.add(site.id)
                    pending.append(site)
                    yield site
        except SharePointClientError as exc:
            self.report.failure(
                title=_SITE_DISCOVERY_FAILED_TITLE,
                message=_SITE_DISCOVERY_FAILED_MESSAGE,
                context=self.config.site.hostname,
                exc=exc,
            )
        # getAllSites may list only site collections; subsites are read from each
        # site so stale-entity removal does not treat them as deleted. One site's
        # failure must not stop the walk of the others.
        while pending:
            parent = pending.popleft()
            if self._is_skipped_personal_site(parent):
                continue
            try:
                subsites = list(self.client.list_subsites(parent.id))
            except SharePointClientError as exc:
                self.report.failure(
                    title=_SUBSITES_UNLISTED_TITLE,
                    message=_SUBSITES_UNLISTED_MESSAGE,
                    context=parent.path,
                    exc=exc,
                )
                continue
            for site in subsites:
                if site.id not in seen:
                    seen.add(site.id)
                    pending.append(site)
                    yield site

    def _is_skipped_personal_site(self, site: SharePointSite) -> bool:
        return self.config.site.skip_personal_sites and site.path.lower().startswith(
            _PERSONAL_SITE_PREFIX
        )

    def _iter_sites(self) -> Iterable[SharePointSite]:
        # Listed once per run: mode 'both' walks the sites twice, and a second
        # search would double the API calls and any failure it reports.
        if self._sites is None:
            source = (
                self._iter_configured_sites()
                if self.config.site.site_paths
                else self._iter_discovered_sites()
            )
            self._sites = list(source)
        return self._sites

    def _iter_allowed_sites(self) -> Iterable[SharePointSite]:
        for site in self._iter_sites():
            self.report.report_site_scanned(site.id)
            if self._is_skipped_personal_site(site):
                logger.debug(
                    f"Site '{site.path}' is a personal OneDrive site; "
                    "skipping (set skip_personal_sites: false to include)."
                )
                continue
            if not self.config.site.site_pattern.allowed(site.path):
                logger.debug(f"Site '{site.path}' excluded by site_pattern; skipping.")
                continue
            yield site

    def _iter_allowed_drives(self, site: SharePointSite) -> Iterable[SharePointDrive]:
        for drive in self.client.list_drives(site.id):
            if not drive.is_document_library:
                continue
            self.report.report_library_scanned(drive.id)
            if not self.config.site.library_pattern.allowed(drive.name):
                logger.debug(
                    f"Library '{drive.name}' in site '{site.path}' "
                    "excluded by library_pattern; skipping."
                )
                continue
            yield drive

    def _get_data_lake_workunits(self) -> Iterable[MetadataWorkUnit]:
        allowed_extensions = frozenset(self.config.file_types)
        wu_creator = ContainerWUCreator(
            self.platform,
            self.config.platform_instance,
            self.config.env,
        )

        for site in self._iter_allowed_sites():
            try:
                yield from self._iter_site_data_lake(
                    site, allowed_extensions, wu_creator
                )
                self.report.report_site_processed(site.id)
            except _LimitReached:
                return
            except ServerEmbeddingRunError:
                raise
            except Exception as exc:
                self.report.report_site_failed(site.id, site.path, exc)
                if not self.config.advanced.continue_on_failure:
                    raise

    def _iter_site_data_lake(
        self,
        site: SharePointSite,
        allowed_extensions: frozenset,
        wu_creator: ContainerWUCreator,
    ) -> Iterable[MetadataWorkUnit]:
        for drive in self._iter_allowed_drives(site):
            for item in self.client.list_items_recursive(site.id, drive.id, drive.name):
                if item.extension not in allowed_extensions:
                    self.report.report_file_skipped()
                    continue

                if self.report.files_processed >= self.config.max_files:
                    self.report.report_limit_reached("max_files", self.config.max_files)
                    raise _LimitReached()

                self.report.report_file_scanned(item.size)
                try:
                    yield from self._ingest_file(site, drive, item, wu_creator)
                    self.report.report_file_processed()
                except Exception as exc:
                    self.report.report_file_failed(item.full_path(drive.name), exc)
                    if not self.config.advanced.continue_on_failure:
                        raise
            self.report.report_library_processed()

    def _ingest_file(
        self,
        site: SharePointSite,
        drive: SharePointDrive,
        item: SharePointItem,
        wu_creator: ContainerWUCreator,
    ) -> Iterable[MetadataWorkUnit]:
        """Emit Dataset MCPs for a single SharePoint file."""
        logical_path = self._build_dataset_path(site, drive, item)
        dataset_urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=logical_path,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        aspects: List[Optional[_Aspect]] = []

        if self.config.platform_instance:
            aspects.append(
                DataPlatformInstanceClass(
                    platform=make_data_platform_urn(self.platform),
                    instance=make_dataplatform_instance_urn(
                        self.platform, self.config.platform_instance
                    ),
                )
            )

        aspects.append(
            DatasetPropertiesClass(
                name=item.name,
                description="",
                externalUrl=item.web_url,
                customProperties={
                    "site": site.display_name,
                    "library": drive.name,
                    "size_bytes": str(item.size),
                    "mime_type": item.mime_type or "",
                    "last_modified": item.last_modified.isoformat(),
                    "created": item.created.isoformat(),
                },
            )
        )

        if item.size > 0 and item.extension.lower() in SCHEMA_INFERRABLE_EXTENSIONS:
            schema = self._try_infer_schema(drive, item)
            if schema is not None:
                data_platform_urn = make_data_platform_urn(self.platform)
                aspects.append(
                    SchemaMetadata(
                        schemaName=item.name,
                        platform=data_platform_urn,
                        version=0,
                        hash="",
                        fields=schema,
                        platformSchema=OtherSchemaClass(rawSchema=""),
                    )
                )
            else:
                self.report.files_without_schema += 1
        elif item.size == 0:
            logger.debug(f"Skipping schema inference for empty file '{item.name}'.")

        aspects.append(
            OperationClass(
                timestampMillis=int(time.time() * 1000),
                lastUpdatedTimestamp=int(item.last_modified.timestamp() * 1000),
                operationType=OperationTypeClass.UPDATE,
            )
        )

        for mcp in MetadataChangeProposalWrapper.construct_many(
            entityUrn=dataset_urn,
            aspects=aspects,
        ):
            yield mcp.as_workunit()

        yield from self._emit_container_hierarchy(
            site, drive, item, dataset_urn, wu_creator
        )

    def _try_infer_schema(
        self, drive: SharePointDrive, item: SharePointItem
    ) -> Optional[list]:
        path = item.full_path(drive.name)
        if item.size > self.config.max_file_size_bytes:
            self.report.report_file_too_large(path)
            return None
        try:
            file_bytes = self.client.download_file_bytes(
                drive.id, item, self.config.max_file_size_bytes
            )
            return infer_schema(item, file_bytes, self.config.max_rows)
        except SharePointFileTooLargeError:
            self.report.report_file_too_large(path)
            return None
        except Exception as exc:
            # The Dataset is still emitted, so this is not a partial read.
            self.report.report_schema_inference_failed(path, exc)
            return None

    def _build_dataset_path(
        self,
        site: SharePointSite,
        drive: SharePointDrive,
        item: SharePointItem,
    ) -> str:
        parts = [
            self.config.site.hostname,
            site.path.strip("/"),
            drive.name,
        ]
        if item.parent_path:
            parts.append(item.parent_path.strip("/"))
        parts.append(item.name)
        return "/".join(p for p in parts if p)

    def _emit_container_hierarchy(
        self,
        site: SharePointSite,
        drive: SharePointDrive,
        item: SharePointItem,
        dataset_urn: str,
        wu_creator: ContainerWUCreator,
    ) -> Iterable[MetadataWorkUnit]:
        """Emit deduplicated container entities for Site → Library → Folder… → Dataset."""
        site_abs_path = f"{self.config.site.hostname}{site.path}"
        site_key = wu_creator.gen_folder_key(site_abs_path)
        yield from wu_creator.create_emit_containers(
            container_key=site_key,
            name=site.display_name or site.name,
            sub_types=[DatasetContainerSubTypes.SHAREPOINT_SITE],
        )

        library_abs_path = f"{site_abs_path}/{drive.name}"
        library_key = wu_creator.gen_folder_key(library_abs_path)
        yield from wu_creator.create_emit_containers(
            container_key=library_key,
            name=drive.name,
            sub_types=[DatasetContainerSubTypes.SHAREPOINT_DOCUMENT_LIBRARY],
            parent_container_key=site_key,
        )

        parent_key = library_key
        if item.parent_path:
            cumulative = library_abs_path
            for segment in item.parent_path.strip("/").split("/"):
                if not segment:
                    continue
                cumulative = f"{cumulative}/{segment}"
                folder_key = wu_creator.gen_folder_key(cumulative)
                yield from wu_creator.create_emit_containers(
                    container_key=folder_key,
                    name=segment,
                    sub_types=[DatasetContainerSubTypes.FOLDER],
                    parent_container_key=parent_key,
                )
                parent_key = folder_key

        yield from add_dataset_to_container(parent_key, dataset_urn)

    def _get_parseable_file_types(self) -> FrozenSet[str]:
        missing = sorted(
            ext for ext in self.config.document_file_types if not _has_parser(ext)
        )
        if missing:
            self.report.report_missing_parsers(missing)
        return frozenset(self.config.document_file_types).difference(missing)

    def _get_document_workunits(self) -> Iterable[MetadataWorkUnit]:
        doc_file_types = (
            self._get_parseable_file_types()
            if self.config.ingest_files
            else frozenset()
        )
        for site in self._iter_allowed_sites():
            try:
                if self.config.ingest_pages:
                    yield from self._iter_site_pages(site)
                if self.config.ingest_files:
                    yield from self._iter_site_doc_files(site, doc_file_types)
                self.report.report_site_processed(site.id)
            except _LimitReached:
                return
            except ServerEmbeddingRunError:
                raise
            except Exception as exc:
                self.report.report_site_failed(site.id, site.path, exc)
                if not self.config.advanced.continue_on_failure:
                    raise

    def _check_document_limit(self) -> None:
        limit = self.config.max_documents
        docs_so_far = self.report.pages_processed + self.report.doc_files_processed
        if limit > 0 and docs_so_far >= limit:
            self.report.num_documents_limit_reached = True
            self.report.report_limit_reached("max_documents", limit)
            raise _LimitReached()

    def _iter_site_pages(self, site: SharePointSite) -> Iterable[MetadataWorkUnit]:
        try:
            pages = list(self.client.list_pages(site.id))
        except SharePointClientError as exc:
            if exc.status_code == 404:
                # The site has no Site Pages library, so it has no pages to keep.
                self.report.pages_unavailable_sites += 1
                return
            # Library files can still be read when the pages API is unavailable.
            self.report.report_pages_unlisted(site.path, exc)
            return
        for page in pages:
            self._check_document_limit()
            self.report.report_page_scanned()
            try:
                yield from self._ingest_page(site, page)
                self.report.report_page_processed()
            except (_LimitReached, ServerEmbeddingRunError):
                raise
            except Exception as exc:
                self.report.report_page_failed(page.id, site.path, exc)
                if not self.config.advanced.continue_on_failure:
                    raise

    def _ingest_page(
        self, site: SharePointSite, page: SharePointPage
    ) -> Iterable[MetadataWorkUnit]:
        html = self.client.get_page_html(site.id, page.id) if page.has_canvas else ""
        text = _strip_html(html) or page.title
        self.report.report_text_extracted(len(text))

        instance_id = self.config.platform_instance or self.config.site.hostname
        doc_id = f"sharepoint-{instance_id}-{page.id}"
        document_urn = f"urn:li:document:{doc_id}"

        doc = Document.create_external_document(
            id=doc_id,
            title=page.title,
            platform=self.platform,
            external_url=page.web_url,
            external_id=page.id,
            text=text,
            status=DocumentStateClass.PUBLISHED,
            custom_properties={
                "site": site.display_name or site.name,
                "site_path": site.path,
                "content_type": "page",
            },
            created_time=page.created,
            last_modified_time=page.last_modified,
        )

        if self.config.platform_instance:
            doc._set_aspect(
                DataPlatformInstanceClass(
                    platform=make_data_platform_urn(self.platform),
                    instance=make_dataplatform_instance_urn(
                        self.platform, self.config.platform_instance
                    ),
                )
            )

        doc._set_aspect(self._build_page_browse_path(site))

        for wu in doc.as_workunits():
            yield wu

        yield from self._emit_page_embeddings(document_urn, page.title, text)

    def _build_page_browse_path(self, site: SharePointSite) -> BrowsePathsV2Class:
        return BrowsePathsV2Class(
            path=[
                BrowsePathEntryClass(id=self.config.site.hostname),
                BrowsePathEntryClass(id=site.path.strip("/") or site.display_name),
                BrowsePathEntryClass(id="Pages"),
            ]
        )

    def _emit_page_embeddings(
        self, document_urn: str, title: str, text: str
    ) -> Iterable[MetadataWorkUnit]:
        if self.chunking_source is None:
            return
        elements = [
            {
                "type": "NarrativeText",
                "text": text,
                "metadata": {"title": title},
            }
        ]
        try:
            yield from self.chunking_source.process_elements_inline(
                document_urn=document_urn,
                elements=elements,
            )
        except ServerEmbeddingRunError:
            # A server-wide embedding failure: no other document can succeed.
            raise
        except Exception as exc:
            self.report.report_embedding_failed(document_urn, exc)

    def _iter_site_doc_files(
        self, site: SharePointSite, allowed_extensions: FrozenSet[str]
    ) -> Iterable[MetadataWorkUnit]:
        for drive in self._iter_allowed_drives(site):
            for item in self.client.list_items_recursive(site.id, drive.id, drive.name):
                if item.extension not in allowed_extensions:
                    if item.extension in self.config.document_file_types:
                        # The missing parser is reported once, before the walk.
                        self.report.report_doc_file_skipped()
                    continue
                if item.size == 0:
                    # An empty file has no text to index.
                    self.report.report_doc_file_skipped()
                    continue
                if item.size > self.config.max_file_size_bytes:
                    self._skip_oversized_doc_file(drive, item)
                    continue

                self._check_document_limit()
                self.report.doc_files_scanned += 1
                try:
                    yield from self._ingest_doc_file(site, drive, item)
                    self.report.doc_files_processed += 1
                except (_LimitReached, ServerEmbeddingRunError):
                    raise
                except SharePointFileTooLargeError:
                    self._skip_oversized_doc_file(drive, item)
                except (ImportError, UnsupportedFileFormatError) as exc:
                    # unstructured picks the parser from the content, so a mislabelled
                    # file can need one that no type in document_file_types needs.
                    self.report.report_doc_file_unparseable(
                        item.full_path(drive.name), exc
                    )
                except Exception as exc:
                    self.report.report_doc_file_failed(item.full_path(drive.name), exc)
                    if not self.config.advanced.continue_on_failure:
                        raise

    def _doc_file_id(self, drive: SharePointDrive, item: SharePointItem) -> str:
        # Keyed on Graph ids, so renames keep the entity and the entity and its
        # embeddings share one URN. Graph item ids are unique only within a drive.
        instance_id = self.config.platform_instance or self.config.site.hostname
        return f"sharepoint-{instance_id}-file-{drive.id}-{item.id}"

    def _skip_oversized_doc_file(
        self, drive: SharePointDrive, item: SharePointItem
    ) -> None:
        # Out of scope like a file outside document_file_types, so a warning: a
        # failure would skip stale-entity removal for the whole run on every run
        # while the file stays too big. A Document from an earlier run is removed.
        self.report.report_doc_file_too_large(item.full_path(drive.name))

    def _ingest_doc_file(
        self,
        site: SharePointSite,
        drive: SharePointDrive,
        item: SharePointItem,
    ) -> Iterable[MetadataWorkUnit]:
        """Emit Document MCPs for a single Office file via unstructured."""
        file_bytes = self.client.download_file_bytes(
            drive.id, item, self.config.max_file_size_bytes
        )
        # A partitioning error propagates to the caller, which reports a file whose
        # content unstructured does not recognise as skipped and any other error as a
        # failure, so the document is not removed as stale. The file name lets
        # unstructured pick a parser when Graph reports no or a generic mimeType.
        elements = partition(
            file=io.BytesIO(file_bytes),
            content_type=item.mime_type,
            metadata_filename=item.name,
        )
        element_dicts = [
            {"type": type(e).__name__, "text": str(e), "metadata": {}} for e in elements
        ]

        doc_id = self._doc_file_id(drive, item)
        document_urn = f"urn:li:document:{doc_id}"
        title = self.document_builder.title_extractor.extract_title(
            element_dicts, item.name
        )
        assert title is not None
        text = self.document_builder.content_mapper.extract_text_content(element_dicts)

        doc = Document.create_external_document(
            id=doc_id,
            title=title,
            platform=self.platform,
            external_url=item.web_url,
            external_id=item.id,
            text=text,
            status=DocumentStateClass.PUBLISHED,
            custom_properties={
                "site": site.display_name or site.name,
                "site_path": site.path,
                "library": drive.name,
                "file_name": item.name,
                "content_type": "file",
            },
            created_time=item.created,
            last_modified_time=item.last_modified,
        )

        if self.config.platform_instance:
            doc._set_aspect(
                DataPlatformInstanceClass(
                    platform=make_data_platform_urn(self.platform),
                    instance=make_dataplatform_instance_urn(
                        self.platform, self.config.platform_instance
                    ),
                )
            )

        yield from doc.as_workunits()

        self.report.report_text_extracted(len(text))
        yield from self._emit_page_embeddings(document_urn, title, text)

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        """Validate SharePoint Graph API credentials."""
        try:
            config = SharePointSourceConfig.model_validate(config_dict)
        except Exception as exc:
            return TestConnectionReport(
                internal_failure=True,
                internal_failure_reason=f"Failed to parse config: {exc}",
            )

        client = SharePointClient(auth=config.auth, hostname=config.site.hostname)

        site_paths = config.site.site_paths
        try:
            # With Sites.Selected the app cannot read the root site, so check a
            # configured site instead.
            if site_paths:
                client.get_site(site_paths[0])
            else:
                client.test_connectivity()
            basic_connectivity = CapabilityReport(capable=True)
        except SharePointClientError as exc:
            return TestConnectionReport(
                basic_connectivity=CapabilityReport(
                    capable=False,
                    failure_reason=str(exc),
                    mitigation_message=(
                        "Verify tenant_id, client_id, and credentials are correct. "
                        "Ensure the app has Sites.Read.All and Files.Read.All "
                        "Microsoft Graph API permissions with admin consent."
                    ),
                )
            )
        except Exception as exc:
            return TestConnectionReport(
                basic_connectivity=CapabilityReport(
                    capable=False,
                    failure_reason=f"Unexpected error: {exc}",
                    mitigation_message=(
                        "Check that the 'msal' Python package is installed and "
                        "network connectivity to graph.microsoft.com is available."
                    ),
                )
            )

        capability_report: dict = {}

        try:
            if site_paths:
                for path in site_paths:
                    client.get_site(path)
                sites_found = f"Read all {len(site_paths)} configured site(s)."
            else:
                # One page only: listing every site in a large tenant can outlast
                # the test-connection timeout.
                first_site = next(iter(client.list_sites()), None)
                sites_found = (
                    f"Listed sites; first match: {first_site.path}."
                    if first_site
                    else "Listed sites; none match the hostname."
                )
            capability_report["Site Discovery"] = CapabilityReport(
                capable=True,
                failure_reason=sites_found,
            )
        except SharePointClientError as exc:
            capability_report["Site Discovery"] = CapabilityReport(
                capable=False,
                failure_reason=str(exc),
                mitigation_message=(
                    "Verify the site paths and that the app has access to them "
                    "(Sites.Selected granted on each site)."
                    if site_paths
                    else "Verify Sites.Read.All permission is granted."
                ),
            )

        return TestConnectionReport(
            basic_connectivity=basic_connectivity,
            capability_report=capability_report,
        )
