from typing import Callable, Dict, Iterable, List, Optional, Set, TypeVar

import requests
from pydantic import ValidationError

from datahub.emitter.mce_builder import make_domain_urn, make_user_urn
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.common.subtypes import GenericContainerSubTypes
from datahub.ingestion.source.hubspot.client import (
    HubSpotApiError,
    HubSpotAuthError,
    HubSpotClient,
)
from datahub.ingestion.source.hubspot.config import HubSpotSourceConfig
from datahub.ingestion.source.hubspot.constants import (
    DEFAULT_ACCOUNT_NAME,
    HubSpotFolder,
    ReportEntry,
    ReportSeverity,
)
from datahub.ingestion.source.hubspot.models import (
    AccountCustomProperties,
    AccountDetails,
    FilterReferences,
    ObjectState,
    PropertyRef,
    ResolvedPropertyRefs,
)
from datahub.ingestion.source.hubspot.report import HubSpotSourceReport
from datahub.ingestion.source.hubspot.urns import HubSpotFolderKey, HubSpotUrns
from datahub.ingestion.source.hubspot.utils import normalise_email
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    OwnerClass,
    OwnershipTypeClass,
)
from datahub.sdk.container import Container
from datahub.utilities.registries.domain_registry import DomainRegistry

FAMILY_ERRORS = (HubSpotApiError, requests.RequestException, ValidationError)

ResultT = TypeVar("ResultT")


class HubSpotRunContext:
    # State shared by the extractors of one run: objects are loaded first so forms,
    # segments and workflows can resolve the properties they reference.
    def __init__(
        self,
        config: HubSpotSourceConfig,
        report: HubSpotSourceReport,
        client: HubSpotClient,
        graph: Optional[DataHubGraph],
    ) -> None:
        self.config = config
        self.report = report
        self.client = client
        self.urns = HubSpotUrns(
            platform_instance=config.platform_instance, env=config.env
        )
        self.account: Optional[AccountDetails] = None
        self.user_emails_by_id: Dict[str, str] = {}
        self.objects_by_type_id: Dict[str, ObjectState] = {}
        self.emitted_form_ids: Set[str] = set()
        self.emitted_list_ids: Set[str] = set()
        # Object lineage replaces the stored aspect only when every form and data sync
        # connection was read; a partial read must not erase edges it did not see.
        self.form_lineage_complete = not config.include_forms
        self.data_sync_lineage_complete = not config.include_data_sync
        # Domain names are resolved to their URNs once, through DataHub.
        self.domain_registry = DomainRegistry(
            cached_domains=list(config.domain), graph=graph
        )

    @property
    def object_lineage_complete(self) -> bool:
        return self.form_lineage_complete and self.data_sync_lineage_complete

    def report_entry(
        self,
        entry: ReportEntry,
        severity: ReportSeverity,
        exc: BaseException,
        context: Optional[str] = None,
    ) -> None:
        log = (
            self.report.failure
            if severity == ReportSeverity.FAILURE
            else self.report.warning
        )
        log(title=entry.title, message=entry.message, context=context, exc=exc)

    def read_or_report(
        self,
        read: Callable[[], ResultT],
        entry: ReportEntry,
        severity: ReportSeverity,
        context: Optional[str] = None,
    ) -> Optional[ResultT]:
        # An auth failure means every later call fails too, so it always ends the run.
        try:
            return read()
        except HubSpotAuthError:
            raise
        except FAMILY_ERRORS as e:
            self.report_entry(entry, severity, e, context)
            return None

    def account_workunits(self) -> Iterable[MetadataWorkUnit]:
        # Emitted even when the account read failed, so stale-entity removal keeps the
        # root of every browse path; its properties are left out then, so a transient
        # failure does not replace the stored account name.
        account = self.account
        container = Container(
            self.urns.account_key(),
            display_name=(account.portal_name if account else None)
            or DEFAULT_ACCOUNT_NAME,
            extra_properties=AccountCustomProperties.build(account).as_dict()
            if account
            else None,
            subtype=GenericContainerSubTypes.HUBSPOT_ACCOUNT,
        )
        for workunit in container.as_workunits():
            if account is None and workunit.get_aspect_of_type(
                ContainerPropertiesClass
            ):
                continue
            yield workunit

    def folder_container(self, folder: HubSpotFolder) -> Container:
        return Container(
            self.urns.folder_key(folder),
            display_name=folder.value,
            subtype=GenericContainerSubTypes.HUBSPOT_FOLDER,
        )

    def folder(self, folder: HubSpotFolder) -> HubSpotFolderKey:
        return self.urns.folder_key(folder)

    def ui_url(self, template: str, **ids: str) -> Optional[str]:
        return self.account.ui_url(template, **ids) if self.account else None

    def owners(
        self,
        user_ids: Iterable[Optional[str]],
        emails: Iterable[Optional[str]] = (),
    ) -> Optional[List[OwnerClass]]:
        if not self.config.include_ownership:
            return None
        resolved = [
            normalise_email(email) for email in emails if email and email.strip()
        ]
        for user_id in user_ids:
            if not user_id:
                continue
            email = self.user_emails_by_id.get(user_id)
            if email is None:
                self.report.num_owners_unresolved += 1
                continue
            resolved.append(email)
        urns = dict.fromkeys(make_user_urn(email) for email in resolved)
        owners = [
            OwnerClass(owner=urn, type=OwnershipTypeClass.TECHNICAL_OWNER)
            for urn in urns
        ]
        return owners or None

    def domain_for(self, name: str) -> Optional[str]:
        for domain, pattern in self.config.domain.items():
            if pattern.allowed(name):
                # The registry passes a bare domain id through unchanged.
                return make_domain_urn(self.domain_registry.get_domain_urn(domain))
        return None

    def object_state(self, object_type_id: Optional[str]) -> Optional[ObjectState]:
        if not object_type_id:
            return None
        return self.objects_by_type_id.get(object_type_id)

    def object_urn(self, state: ObjectState) -> str:
        return self.urns.dataset(state.object_type.name)

    def resolve_properties(self, refs: Iterable[PropertyRef]) -> ResolvedPropertyRefs:
        dataset_urns: Set[str] = set()
        field_urns: Set[str] = set()
        for ref in refs:
            state = self.object_state(ref.object_type_id)
            if state is None:
                self.report.num_property_refs_unresolved += 1
                continue
            dataset_urn = self.object_urn(state)
            dataset_urns.add(dataset_urn)
            if ref.name in state.field_names():
                field_urns.add(self.urns.field(dataset_urn, ref.name))
            else:
                self.report.num_property_refs_unresolved += 1
        return ResolvedPropertyRefs(
            dataset_urns=dataset_urns, field_urns=sorted(field_urns)
        )

    def form_and_list_urns(self, refs: FilterReferences) -> Set[str]:
        # Only referenced forms and segments this run emits are linked, so lineage
        # never points at an entity the patterns filtered out.
        urns = {
            self.urns.form(form_id)
            for form_id in refs.form_ids
            if form_id in self.emitted_form_ids
        }
        urns.update(
            self.urns.segment(list_id)
            for list_id in refs.list_ids
            if list_id in self.emitted_list_ids
        )
        return urns
