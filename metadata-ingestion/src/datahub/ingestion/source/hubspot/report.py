from dataclasses import dataclass, field
from typing import Optional

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclass
class HubSpotSourceReport(StaleEntityRemovalSourceReport):
    portal_id: Optional[int] = None
    data_hosting_location: Optional[str] = None
    api_requests: int = 0

    num_objects_scanned: int = 0
    num_objects_skipped: int = 0
    num_objects_failed: int = 0
    num_custom_objects_scanned: int = 0
    num_properties_scanned: int = 0
    num_properties_filtered: int = 0
    num_unknown_property_types: int = 0
    num_sensitivity_levels_rejected: int = 0
    num_property_refs_unresolved: int = 0
    num_association_foreign_keys: int = 0
    num_association_pairs_skipped: int = 0
    num_pipelines_scanned: int = 0
    num_record_counts: int = 0
    num_lists_scanned: int = 0
    num_lists_filtered: int = 0
    num_lists_deleted: int = 0
    num_forms_scanned: int = 0
    num_forms_filtered: int = 0
    num_form_fields_unmapped: int = 0
    num_workflows_scanned: int = 0
    num_workflows_filtered: int = 0
    num_workflow_actions_scanned: int = 0
    num_workflow_actions_without_lineage: int = 0
    num_workflow_actions_without_id: int = 0
    num_hubdb_tables_scanned: int = 0
    num_hubdb_tables_filtered: int = 0
    num_hubdb_tables_deleted: int = 0
    num_dashboards_scanned: int = 0
    num_dashboards_filtered: int = 0
    num_dashboard_widgets_without_report: int = 0
    num_reports_scanned: int = 0
    num_reports_filtered: int = 0
    num_calculated_property_lineage: int = 0
    num_data_sync_accounts_unmapped: int = 0
    num_data_sync_connections_scanned: int = 0
    num_data_sync_connections_skipped: int = 0
    num_data_sync_field_mappings_scanned: int = 0
    num_data_sync_field_mappings_skipped: int = 0
    num_users_scanned: int = 0
    num_users_without_email: int = 0
    num_teams_scanned: int = 0
    num_owners_unresolved: int = 0

    filtered_objects: LossyList[str] = field(default_factory=LossyList)
    unavailable_objects: LossyList[str] = field(default_factory=LossyList)
    filtered_lists: LossyList[str] = field(default_factory=LossyList)
    filtered_forms: LossyList[str] = field(default_factory=LossyList)
    filtered_workflows: LossyList[str] = field(default_factory=LossyList)
    filtered_hubdb_tables: LossyList[str] = field(default_factory=LossyList)
    filtered_dashboards: LossyList[str] = field(default_factory=LossyList)
    filtered_reports: LossyList[str] = field(default_factory=LossyList)
    unknown_workflow_action_types: LossyList[str] = field(default_factory=LossyList)

    def report_object_filtered(self, name: str) -> None:
        self.num_objects_skipped += 1
        self.filtered_objects.append(name)

    def report_object_unavailable(self, name: str) -> None:
        self.num_objects_skipped += 1
        self.unavailable_objects.append(name)

    def report_form_filtered(self, name: str) -> None:
        self.num_forms_filtered += 1
        self.filtered_forms.append(name)

    def report_list_filtered(self, name: str) -> None:
        self.num_lists_filtered += 1
        self.filtered_lists.append(name)

    def report_workflow_filtered(self, name: str) -> None:
        self.num_workflows_filtered += 1
        self.filtered_workflows.append(name)

    def report_hubdb_table_filtered(self, name: str) -> None:
        self.num_hubdb_tables_filtered += 1
        self.filtered_hubdb_tables.append(name)

    def report_dashboard_filtered(self, name: str) -> None:
        self.num_dashboards_filtered += 1
        self.filtered_dashboards.append(name)

    def report_report_filtered(self, name: str) -> None:
        self.num_reports_filtered += 1
        self.filtered_reports.append(name)
