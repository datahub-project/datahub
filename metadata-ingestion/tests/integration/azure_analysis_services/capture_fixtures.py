import argparse
import pathlib
from typing import Dict, List

import yaml

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.azure_analysis_services.xmla_client import (
    XmlaClient,
    XmlaClientError,
    _parse_xml,
)

# Maps a token that appears in an outgoing XMLA request body to the fixture
# filename the captured response should be written to. Order matters: the more
# specific Discover request types are checked before the generic DMV SELECTs so
# a DISCOVER_XML_METADATA request is not mistaken for a rowset query.
_BODY_TOKEN_TO_FILE: Dict[str, str] = {
    constants.DISCOVER_XML_METADATA_REQUEST_TYPE: "metadata.xml",
    constants.DMV_CALC_DEPENDENCY: "calc_dependency.xml",
    constants.DMV_CATALOGS: "catalogs.xml",
    constants.DMV_MODEL: "model.xml",
    constants.DMV_TABLES: "tables.xml",
    constants.DMV_COLUMNS: "columns.xml",
    constants.DMV_MEASURES: "measures.xml",
    constants.DMV_PARTITIONS: "partitions.xml",
    constants.DMV_RELATIONSHIPS: "relationships.xml",
    constants.DMV_ROLES: "roles.xml",
    constants.DMV_DATA_SOURCES: "data_sources.xml",
}


def _install_recorder(client: XmlaClient, out_dir: pathlib.Path) -> List[str]:
    """Tees each raw response to its fixture file and returns the files whose
    response was a SOAP fault, which are not written."""
    original = client._post_soap
    faulted: List[str] = []

    def recording_post_soap(soap_action: str, inner_body: str) -> str:
        response_text = original(soap_action, inner_body)
        for token, filename in _BODY_TOKEN_TO_FILE.items():
            if token in inner_body:
                # An optional DMV the server refuses comes back as an HTTP-200
                # SOAP fault; the client downgrades it to a warning, but it must
                # not be saved as a fixture.
                try:
                    client._raise_on_soap_fault(_parse_xml(response_text))
                except XmlaClientError as e:
                    faulted.append(filename)
                    print(f"NOT captured {token}: {e}")
                    break
                (out_dir / filename).write_text(response_text, encoding="utf-8")
                print(f"captured {token} -> {filename}")
                break
        return response_text

    # Reuses the client's real auth, endpoint resolution, and SOAP transport;
    # we only tee the raw response to disk.
    client._post_soap = recording_post_soap  # type: ignore[method-assign]
    return faulted


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Capture raw XMLA responses from a real Azure Analysis Services / "
            "Power BI Premium endpoint into fixture files for the integration "
            "test. IMPORTANT: the captured XML contains your real catalog, "
            "table, column and connection-string names. Sanitize every file to "
            "generic placeholders before committing (see the confidentiality "
            "rules in AGENTS.md)."
        )
    )
    parser.add_argument(
        "--recipe",
        required=True,
        help="Path to a YAML file holding the source 'config' block (secrets "
        "may live here; keep it under /tmp and never commit it).",
    )
    parser.add_argument(
        "--catalog",
        default=None,
        help="Catalog/model to capture. Defaults to the first discovered model.",
    )
    parser.add_argument(
        "--out-dir",
        default=str(pathlib.Path(__file__).parent / "setup"),
        help="Directory to write the captured fixture XML into.",
    )
    args = parser.parse_args()

    raw = yaml.safe_load(pathlib.Path(args.recipe).read_text(encoding="utf-8"))
    config_dict = raw.get("source", {}).get("config", raw)
    config = AzureAnalysisServicesConfig.model_validate(config_dict)

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    client = XmlaClient(config, AzureAnalysisServicesReport())
    faulted = _install_recorder(client, out_dir)

    catalogs = client.discover_databases()
    if not catalogs:
        raise SystemExit("No catalogs discovered on the endpoint.")
    if args.catalog:
        matches = [c for c in catalogs if c.name == args.catalog]
        if not matches:
            raise SystemExit(f"Catalog not found on the endpoint: {args.catalog}")
        catalog = matches[0]
    else:
        catalog = catalogs[0]
    print(f"capturing model: {catalog.name}")
    client.fetch_tabular_model(catalog)
    client.close()

    if faulted:
        raise SystemExit(
            "Capture failed — the server returned a SOAP fault for: "
            + ", ".join(sorted(faulted))
        )
    missing = _missing_fixtures(out_dir, config)
    if missing:
        raise SystemExit(
            "Capture incomplete — these expected fixtures were never written: "
            + ", ".join(sorted(missing))
            + ".\nA disabled toggle or a DMV the server refused leaves an "
            "incomplete setup dir; regenerating the golden from it would produce "
            "a silently wrong golden. Re-run with the relevant toggles enabled "
            "and confirm the server returns every required DMV."
        )
    print(
        "Done. Review and sanitize the fixture files before committing, then "
        "regenerate the golden with:\n"
        "  pytest tests/integration/azure_analysis_services/test_aas_ingest.py "
        "--update-golden-files"
    )


def _missing_fixtures(
    out_dir: pathlib.Path, config: AzureAnalysisServicesConfig
) -> set:
    # Files captured only when their feature toggle is enabled are exempt when
    # that toggle is off; everything else is unconditionally expected.
    optional_by_toggle = {
        "metadata.xml": config.extract_model_definition,
        "calc_dependency.xml": config.extract_column_level_lineage,
        "roles.xml": config.extract_roles,
    }
    expected = {
        filename
        for filename in _BODY_TOKEN_TO_FILE.values()
        if optional_by_toggle.get(filename, True)
    }
    return {name for name in expected if not (out_dir / name).exists()}


if __name__ == "__main__":
    main()
