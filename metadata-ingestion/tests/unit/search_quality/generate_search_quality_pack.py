"""Write search-quality judgments and the Cranfield shard into the datapack.

The longtail-ecommerce catalog is the committed business shard. Ecommerce
entities in that shard came from showcase-ecommerce and are not rebuilt.
This script does not read Elasticsearch index snapshots. Judgments stay in
judgments.json and are not listed in index.json. Regeneration is
deterministic: audit stamps use one fixed time.
"""

from __future__ import annotations

import gc
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any, Iterable

PACK_TIME = 1700000000000
ACTOR = "urn:li:corpuser:datahub"
CRANFIELD_PLATFORM = "urn:li:dataPlatform:cranfield"
PROBE_PLATFORM = "urn:li:dataPlatform:catalogprobe"
PROBE_PROPERTY = "urn:li:structuredProperty:catalogProbeTier"
# Nonce words. A real word such as "tier" is already a dataset name, and that
# name outranks the property, so the light rung would stop on the wrong hit.
FULLTEXT_PROBE_VALUE = "Zephyrical Quorvane Plinth"
FULLTEXT_PROBE_TOKENS = ("zephyrical", "quorvane", "plinth")
FULLTEXT_PROBE_FIELD = "structuredProperties.catalogProbeTier"
SEARCHABLE_TEXT_FIELDS = frozenset(
    {"name", "qualifiedName", "description", "title", "displayName", "text"}
)
STRING_OPT_IN_PROPERTY = "urn:li:structuredProperty:packStringSearch"
STRING_OPT_OUT_PROPERTY = "urn:li:structuredProperty:packStringFilter"
URN_OPT_IN_PROPERTY = "urn:li:structuredProperty:packUrnSearch"
URN_OPT_OUT_PROPERTY = "urn:li:structuredProperty:packUrnFilter"
BOOSTED_PROPERTY = "urn:li:structuredProperty:packBoostedLabel"
SORT_SET_PROPERTY = "urn:li:structuredProperty:sortProbeSet"
SORT_COUNT_PROPERTY = "urn:li:structuredProperty:sortProbeCount"
SORT_SET_VALUE = "sortprobe"
# Nonce tokens. Each one is absent from the dataset name, qualified name, and
# description, so a hit can come only from the isolated field.
FIELD_PROBE_COLUMN = "brindlepath"
FIELD_PROBE_DESCRIPTION = "brindledesc"
FIELD_PROBE_TAG = "brindletag"
FIELD_PROBE_TERM = "brindleterm"
FIELD_PROBE_OTHER = "brindlebin"
FIELD_PROBE_STEM = "thimble"
FIELD_PROBE_STEM_QUERY = "thimbles"
FIELD_PROBE_TOKENS = (
    FIELD_PROBE_COLUMN,
    FIELD_PROBE_DESCRIPTION,
    FIELD_PROBE_TAG,
    FIELD_PROBE_TERM,
    FIELD_PROBE_OTHER,
    FIELD_PROBE_STEM,
    FIELD_PROBE_STEM_QUERY,
)
BUSINESS_SHARD = "03-longtail-ecommerce.json"
TIMESERIES_SHARD = "04-longtail-ecommerce-timeseries.json"
LONG_TAIL_SHARDS = (BUSINESS_SHARD, TIMESERIES_SHARD)
SHOWCASE_PREFIX = "b2fd91."
# Container ids from the imported catalog. They do not carry the b2fd91 prefix.
IMPORTED_CONTAINER_URNS = frozenset(
    {
        "urn:li:container:0e66a4ce3f0b2777d96fa518517c02fb",
        "urn:li:container:1a138c9fcb5dc4d763aed13939e022f2",
        "urn:li:container:4aa1e0be707b5eb015fd4ae8a0cee4e6",
        "urn:li:container:50c5d36097aca2fe8b0041805c21f13a",
        "urn:li:container:64a5f47928e5c808819f1385be046bc0",
        "urn:li:container:6c6be2267e33f5735445a49ee7a37573",
        "urn:li:container:6f8674b1605468e8622e14df196d84d1",
        "urn:li:container:7ca6ea867f3c1038d55fda4688e26dab",
        "urn:li:container:7eeb369896b78a39b55f38238779bd8b",
        "urn:li:container:82b021ed6470183a388677899ff77153",
        "urn:li:container:a1b63f1e0516d47949181f804bc4ae9b",
        "urn:li:container:d14215d4dacbab259f768b155825550e",
        "urn:li:container:d6b6aada30bc0a4a5a891d06c9c1815a",
        "urn:li:container:d6fc0dbb637e11fe788d53f86f587a96",
    }
)
IMPORTED_PROPOSAL_COUNT = 2826
IMPORTED_PROPERTY_URNS = (
    "urn:li:structuredProperty:showcase.dataFreshnessSla",
    "urn:li:structuredProperty:showcase.dataQualityScore",
    "urn:li:structuredProperty:showcase.retentionPeriod",
    "urn:li:structuredProperty:showcase.costCenter",
    "urn:li:structuredProperty:showcase.escalationContact",
)
ENTITY_BOOST_NAME = "Order Entry Analytics entityboost"
ENTITY_BOOST_TERM = "urn:li:glossaryTerm:entityboost.orderEntry"
ENTITY_BOOST_NODE = "urn:li:glossaryNode:entityboost.orderEntry"
ENTITY_BOOST_PRODUCT = "urn:li:dataProduct:entityboost.orderEntry"
ENTITY_BOOST_DOMAIN = "urn:li:domain:entityboost.orderEntry"
ENTITY_BOOST_DATASET = (
    "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,entityboost.orderEntry,PROD)"
)

KEYWORD_ENTITY_TYPES = [
    "chart",
    "container",
    "dashboard",
    "dataset",
    "domain",
    "tag",
]
# The smoke suite searches "sample" against the quickstart bootstrap, which this
# pack does not load. These copies give the search-quality instance the same names.
QUICKSTART_SEARCH_DATASETS = (
    ("kafka", "SampleKafkaDataset"),
    ("hdfs", "SampleHdfsDataset"),
    ("hive", "SampleHiveDataset"),
)


def repo_root() -> Path:
    return Path(__file__).resolve().parents[4]


def pack_dir(root: Path | None = None) -> Path:
    return (
        root or repo_root()
    ) / "metadata-io/src/test/resources/datapacks/search-quality"


def stamp() -> dict[str, Any]:
    return {"time": PACK_TIME, "actor": ACTOR}


def change_stamps() -> dict[str, Any]:
    return {"created": stamp(), "lastModified": stamp()}


def mcp(
    entity_urn: str,
    aspect_name: str,
    aspect: dict[str, Any],
    change_type: str = "UPSERT",
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    entity_type = entity_urn.split(":")[2]
    proposal: dict[str, Any] = {
        "entityType": entity_type,
        "entityUrn": entity_urn,
        "changeType": change_type,
        "aspectName": aspect_name,
        "aspect": {"json": aspect},
    }
    if headers:
        proposal["headers"] = headers
    return proposal


def dataset_urn(platform: str, name: str, origin: str = "PROD") -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},{origin})"


AUTOCOMPLETE_NAME = "zzprefixprobe"
AUTOCOMPLETE_DATASET = dataset_urn("catalogprobe", AUTOCOMPLETE_NAME)
PHRASE_AUTOCOMPLETE_QUERY = "Xylarvene Orders Model"
PHRASE_AUTOCOMPLETE_DATASET = dataset_urn("catalogprobe", "xylarvene_orders_model")
REORDERED_AUTOCOMPLETE_DATASET = dataset_urn("catalogprobe", "orders_model_xylarvene")
DESCRIPTION_CONTAIN_DELETED = dataset_urn("catalogprobe", "users_deleted_asset")
DESCRIPTION_CONTAIN_CREATED = dataset_urn("catalogprobe", "users_created_asset")
SHARED_TOKEN_APPLE = dataset_urn("catalogprobe", "shared_token_apple")
SHARED_TOKEN_BANANA = dataset_urn("catalogprobe", "shared_token_banana")
SHARED_TOKEN_QUERY = "xylarvene sources search apple"
# "v3" splits into two tokens, so this three-word query skips light.
UI_FILTER_QUERY = "mirkapath v3 filter"
UI_FILTER_SOURCE = dataset_urn("catalogprobe", "mirka_filter_source")
UI_FILTER_CLI_SOURCE = dataset_urn("catalogprobe", "mirka_filter_cli_source")
UI_FILTER_STRAY = dataset_urn("catalogprobe", "mirka_file")
# Four underscore parts. An empty light result stops instead of continuing.
FOUR_PART_TAG_NAME = "zindle_search_filter_tag"
FOUR_PART_TAG = f"urn:li:tag:{FOUR_PART_TAG_NAME}"

STRING_OPT_IN_DATASET = dataset_urn(
    "dbt", "long_tail_companions.analytics.dogs_in_movies"
)
URN_OPT_IN_DATASET = dataset_urn(
    "snowflake", "long_tail_companions.analytics.b2c_ecommerce"
)
BOOSTED_PROPERTY_DATASET = dataset_urn(
    "dbt", "long_tail_companions.adoption.pet_profiles"
)

# The three tables whose name is exactly pet_profiles.
PET_PROFILE_TABLES = [
    dataset_urn("dbt", "long_tail_companions.adoption.pet_profiles"),
    dataset_urn("mongodb", "adoption.pet_profiles"),
    dataset_urn("snowflake", "long_tail_companions.adoption.pet_profiles"),
]
PET_PROFILE_S3 = dataset_urn("s3", "longtail-core-data/mongo/adoption/pet_profiles")
PET_PROFILE_DASHBOARD = "urn:li:dashboard:(looker,dashboards.14)"
PET_PROFILE_DEEP_DIVE = "urn:li:dashboard:(looker,dashboards.30)"
PET_PROFILE_GRADES = [
    *[(urn, 4) for urn in PET_PROFILE_TABLES],
    (PET_PROFILE_S3, 2),
    (PET_PROFILE_DASHBOARD, 2),
]


def parse_cranfield_documents(path: Path) -> list[dict[str, str]]:
    documents: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    section: str | None = None
    for raw_line in path.read_text(errors="replace").splitlines():
        if raw_line.startswith(".I "):
            if current:
                documents.append(current)
            current = {
                "id": str(int(raw_line[3:].strip())),
                "title": "",
                "abstract": "",
            }
            section = None
            continue
        if current is None:
            continue
        if raw_line.startswith(".") and len(raw_line) == 2:
            marker = raw_line[1]
            section = {"T": "title", "W": "abstract"}.get(marker)
            continue
        if section:
            current[section] = (current[section] + " " + raw_line.strip()).strip()
    if current:
        documents.append(current)
    return documents


def parse_cranfield_queries(path: Path) -> list[dict[str, str]]:
    """Parse cran.qry, keying each query by its position rather than its label.

    The .I labels in cran.qry are the original Cranfield query numbers. They skip
    values and run up to 365, but cranqrel numbers the same 225 queries 1..225 by
    their order in this file. Position is therefore the only valid join key.
    """
    queries: list[dict[str, str]] = []
    collecting = False
    started = False
    text: list[str] = []
    for raw_line in path.read_text(errors="replace").splitlines():
        if raw_line.startswith(".I "):
            if started:
                queries.append(
                    {"id": str(len(queries) + 1), "text": " ".join(text).strip()}
                )
            started = True
            text = []
            collecting = False
            continue
        if raw_line.startswith(".W"):
            collecting = True
            continue
        if collecting:
            text.append(raw_line.strip())
    if started:
        queries.append({"id": str(len(queries) + 1), "text": " ".join(text).strip()})
    return queries


def cranfield_relevance(grade: int) -> int:
    """Convert a cranqrel grade to a gain level where a larger number is better.

    cranqrel runs the other way: 1 is a complete answer, 2 is highly relevant, 3 is
    a useful reference, 4 is of minimum interest, and -1 is of no interest. Scoring
    treats relevance as an exponential gain, so the scale has to be flipped and the
    -1 sentinel folded into a plain non-relevant 0.
    """
    if grade < 1 or grade > 4:
        return 0
    return 5 - grade


def parse_qrels(path: Path) -> dict[str, list[tuple[str, int]]]:
    grades: dict[str, list[tuple[str, int]]] = {}
    for line in path.read_text().splitlines():
        query_id, doc_id, relevance = line.split()
        grades.setdefault(str(int(query_id)), []).append(
            (str(int(doc_id)), cranfield_relevance(int(relevance)))
        )
    return grades


def cranfield_dataset(document: dict[str, str]) -> tuple[str, list[dict[str, Any]]]:
    name = f"cranfield.{document['id']}"
    urn = dataset_urn("cranfield", name)
    properties = {
        "name": document["title"],
        "qualifiedName": name,
        "description": document["abstract"],
    }
    return urn, [mcp(urn, "datasetProperties", properties)]


def _yaml_scalar(value: str) -> Any:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1]
    if value == "true":
        return True
    if value == "false":
        return False
    return value


def bootstrap_platform_aspects(root: Path | None = None) -> dict[str, dict[str, Any]]:
    """dataPlatformInfo aspects from the bootstrap platform registry."""
    path = (
        (root or repo_root())
        / "metadata-service/configuration/src/main/resources/bootstrap_mcps/data-platforms.yaml"
    )
    platforms: dict[str, dict[str, Any]] = {}
    platform_name: str | None = None
    aspect: dict[str, Any] = {}
    in_aspect = False
    for raw in path.read_text().splitlines():
        line = raw.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        if line.startswith("- entityUrn:"):
            if platform_name and aspect:
                platforms[platform_name] = aspect
            platform_name = line.split("urn:li:dataPlatform:", 1)[1].strip()
            aspect = {}
            in_aspect = False
            continue
        if line.startswith("  aspect:"):
            in_aspect = True
            continue
        if in_aspect and line.startswith("    "):
            key, value = line.strip().split(":", 1)
            aspect[key] = _yaml_scalar(value)
            continue
        in_aspect = False
    if platform_name and aspect:
        platforms[platform_name] = aspect
    return platforms


def platform_mcp(
    platform_name: str, bootstrap: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    urn = f"urn:li:dataPlatform:{platform_name}"
    aspect = bootstrap.get(platform_name)
    if aspect is None:
        # Fixture platforms (cranfield, catalogprobe, ranking, longtail_schemas)
        # are not in the bootstrap registry.
        short_name = platform_name if len(platform_name) <= 15 else platform_name[:15]
        aspect = {
            "name": short_name,
            "displayName": platform_name,
            "type": "OTHERS",
            "datasetNameDelimiter": ".",
        }
    else:
        aspect = dict(aspect)
        # DataPlatformInfo.name is limited to 15 characters.
        if isinstance(aspect.get("name"), str) and len(aspect["name"]) > 15:
            aspect["name"] = aspect["name"][:15]
    # Create the aspect only when it is missing. If-None-Match drops the write
    # when bootstrap already stored dataPlatformInfo, instead of failing the load.
    return [
        mcp(
            urn,
            "dataPlatformInfo",
            aspect,
            change_type="CREATE",
            headers={"If-None-Match": "*"},
        )
    ]


def definitions(platforms: Iterable[str]) -> list[dict[str, Any]]:
    proposals: list[dict[str, Any]] = []
    bootstrap = bootstrap_platform_aspects()
    for platform in sorted(set(platforms)):
        proposals.extend(platform_mcp(platform, bootstrap))
    proposals.append(
        mcp(
            PROBE_PROPERTY,
            "propertyDefinition",
            {
                "qualifiedName": "catalogProbeTier",
                "displayName": "Catalog probe tier",
                "valueType": "urn:li:dataType:datahub.string",
                "entityTypes": ["urn:li:entityType:datahub.dataset"],
                "cardinality": "SINGLE",
                "searchConfiguration": {"queryByDefault": True},
            },
        )
    )
    for urn, qualified_name, value_type, search_configuration in [
        (
            STRING_OPT_IN_PROPERTY,
            "packStringSearch",
            "urn:li:dataType:datahub.string",
            {"queryByDefault": True},
        ),
        (
            STRING_OPT_OUT_PROPERTY,
            "packStringFilter",
            "urn:li:dataType:datahub.string",
            {"queryByDefault": False},
        ),
        (
            URN_OPT_IN_PROPERTY,
            "packUrnSearch",
            "urn:li:dataType:datahub.urn",
            {"queryByDefault": True},
        ),
        (
            URN_OPT_OUT_PROPERTY,
            "packUrnFilter",
            "urn:li:dataType:datahub.urn",
            {"queryByDefault": False},
        ),
        (
            BOOSTED_PROPERTY,
            "packBoostedLabel",
            "urn:li:dataType:datahub.string",
            {"queryByDefault": True, "boostScore": 40.0},
        ),
    ]:
        proposals.append(
            mcp(
                urn,
                "propertyDefinition",
                {
                    "qualifiedName": qualified_name,
                    "displayName": qualified_name,
                    "valueType": value_type,
                    "entityTypes": ["urn:li:entityType:datahub.dataset"],
                    "cardinality": "SINGLE",
                    "searchConfiguration": search_configuration,
                },
            )
        )
    proposals.append(
        mcp(
            SORT_SET_PROPERTY,
            "propertyDefinition",
            {
                "qualifiedName": "sortProbeSet",
                "displayName": "Sort probe set",
                "valueType": "urn:li:dataType:datahub.string",
                "entityTypes": [
                    "urn:li:entityType:datahub.dataset",
                    "urn:li:entityType:datahub.chart",
                ],
                "cardinality": "SINGLE",
                "searchConfiguration": {"queryByDefault": False},
            },
        )
    )
    proposals.append(
        mcp(
            SORT_COUNT_PROPERTY,
            "propertyDefinition",
            {
                "qualifiedName": "sortProbeCount",
                "displayName": "Sort probe count",
                "valueType": "urn:li:dataType:datahub.number",
                "entityTypes": ["urn:li:entityType:datahub.dataset"],
                "cardinality": "SINGLE",
                "searchConfiguration": {"queryByDefault": False},
            },
        )
    )
    return proposals


def catalog_probes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    exact = dataset_urn("catalogprobe", "orders_daily")
    typo = dataset_urn("catalogprobe", "widget_ledger")
    synonym = dataset_urn("catalogprobe", "staging_revenue_ledger")
    quoted = dataset_urn("catalogprobe", "quoted_phrase_alpha")
    prop = dataset_urn("catalogprobe", "tier_gold_asset")
    string_opt_out = dataset_urn("catalogprobe", "string_filter_asset")
    urn_opt_in = URN_OPT_IN_DATASET
    urn_opt_out = dataset_urn("catalogprobe", "urn_filter_asset")
    description_competitor = dataset_urn("catalogprobe", "boosted_description_asset")
    fulltext = dataset_urn("catalogprobe", "analyzer_asset")
    identity_name_only = dataset_urn("catalogprobe", "identity_name_only")
    identity_name_and_qualified = dataset_urn(
        "catalogprobe", "identity_name_and_qualified"
    )
    # A dataset key name is the name label, so it cannot stand in for id. These flows
    # keep the same display name and put the query tokens on the id label alone.
    identity_flow_name_only = "urn:li:dataFlow:(catalogprobe,flow_name_only,prod)"
    identity_flow_name_and_id = (
        "urn:li:dataFlow:(catalogprobe,identityprobe_parity,prod)"
    )
    identity_path = dataset_urn("catalogprobe", "identity_path")
    identity_path_partial = dataset_urn("catalogprobe", "identity_path_partial")
    identity_earlier_segment = dataset_urn("catalogprobe", "identity_earlier_segment")
    entities = [
        (
            exact,
            "Catalogprobe Orders Daily",
            "catalogprobe.orders_daily",
            "Daily orders fact table for the catalog probe.",
        ),
        (
            typo,
            "Catalogprobeledger",
            "catalogprobe.widget_ledger",
            "Ledger of widget inventory movements.",
        ),
        (
            synonym,
            "staging catalogprobeledger",
            "catalogprobe.staging_revenue_ledger",
            "Revenue collected in the staging environment.",
        ),
        (
            quoted,
            "catalogprobe quoted phrase",
            "catalogprobe.quoted_phrase_alpha",
            "A dataset whose name is an exact quoted phrase.",
        ),
        (
            prop,
            "Catalogprobe Tier Asset",
            "catalogprobe.tier_gold_asset",
            "Dataset carrying the catalog probe tier property.",
        ),
        (
            string_opt_out,
            "Catalogprobe String Filter Asset",
            "catalogprobe.string_filter_asset",
            "A dataset used to test a structured property excluded from full-text search.",
        ),
        (
            urn_opt_in,
            "Catalogprobe URN Search Asset",
            "catalogprobe.urn_search_asset",
            "A dataset used to test a URN structured property included in search configuration.",
        ),
        (
            urn_opt_out,
            "Catalogprobe URN Filter Asset",
            "catalogprobe.urn_filter_asset",
            "A dataset used to test a URN structured property excluded from full-text search.",
        ),
        (
            description_competitor,
            "Catalogprobe Boosted Description Asset",
            "catalogprobe.boosted_description_asset",
            "Dataset whose description contains the boosted property phrase: packboostalpha packboostbravo.",
        ),
        (
            fulltext,
            "Catalogprobe Analyzer Asset",
            "catalogprobe.analyzer_asset",
            "Dataset carrying a mixed-case structured property for analyzer probes.",
        ),
        (
            dataset_urn("catalogprobe", AUTOCOMPLETE_NAME),
            AUTOCOMPLETE_NAME,
            AUTOCOMPLETE_NAME,
            AUTOCOMPLETE_NAME,
        ),
        (
            PHRASE_AUTOCOMPLETE_DATASET,
            PHRASE_AUTOCOMPLETE_QUERY,
            "catalogprobe.xylarvene_orders_model",
            "Phrase-named catalog probe for autocomplete.",
        ),
        (
            REORDERED_AUTOCOMPLETE_DATASET,
            "Catalogprobe Reordered Name",
            "orders_model.xylarvene",
            "Tokens from the phrase query, stored out of order.",
        ),
        (
            DESCRIPTION_CONTAIN_DELETED,
            "Catalogprobe Users Deleted",
            "catalogprobe.users_deleted_asset",
            "fct_users_deleted",
        ),
        (
            DESCRIPTION_CONTAIN_CREATED,
            "Catalogprobe Users Created",
            "catalogprobe.users_created_asset",
            "fct_users_created",
        ),
        (
            SHARED_TOKEN_APPLE,
            SHARED_TOKEN_QUERY,
            "catalogprobe.shared_token_apple",
            "Shared-token name probe, distinguished by apple.",
        ),
        (
            SHARED_TOKEN_BANANA,
            "xylarvene sources search banana",
            "catalogprobe.shared_token_banana",
            "Shared-token name probe, distinguished by banana.",
        ),
        (
            UI_FILTER_SOURCE,
            "mirkapath v3 filter source",
            "catalogprobe.mirka_filter_source",
            "Filter-query name probe, the UI source.",
        ),
        (
            UI_FILTER_CLI_SOURCE,
            "mirkapath v3 filter cli source",
            "catalogprobe.mirka_filter_cli_source",
            "Filter-query name probe, the CLI source.",
        ),
        (
            UI_FILTER_STRAY,
            "file (mirkapath)",
            "catalogprobe.mirka_file",
            "One-token overlap probe.",
        ),
    ]
    proposals: list[dict[str, Any]] = []
    proposals.append(
        mcp(
            identity_name_only,
            "datasetProperties",
            {
                "name": "identityprobe parity",
                "description": "Name-only identity comparison asset.",
            },
        )
    )
    for urn, name, qualified, description in entities:
        proposals.append(
            mcp(
                urn,
                "datasetProperties",
                {
                    "name": name,
                    "qualifiedName": qualified,
                    "description": description,
                },
            )
        )
    proposals.extend(
        [
            mcp(
                identity_name_and_qualified,
                "datasetProperties",
                {
                    "name": "identityprobe parity",
                    "qualifiedName": "catalogprobe.identityprobe.parity",
                    "description": "Name and qualified-name identity comparison asset.",
                },
            ),
            mcp(
                identity_flow_name_only,
                "dataFlowInfo",
                {
                    "name": "identityprobe parity",
                    "description": "Name-only identity comparison flow.",
                },
            ),
            mcp(
                identity_flow_name_and_id,
                "dataFlowInfo",
                {
                    "name": "identityprobe parity",
                    "description": "Name and id identity comparison flow.",
                },
            ),
            mcp(
                identity_path,
                "datasetProperties",
                {
                    "name": "identityprobe_ledger",
                    "qualifiedName": "catalogprobe.analytics.identityprobe_ledger",
                    "description": "Bounded qualified-name path asset.",
                },
            ),
            mcp(
                identity_path_partial,
                "datasetProperties",
                {
                    "name": "identityprobe_ledger_archive",
                    "qualifiedName": "catalogprobe.analytics.identityprobe_ledger_archive",
                    "description": "Partial qualified-name path distractor.",
                },
            ),
            mcp(
                identity_earlier_segment,
                "datasetProperties",
                {
                    "name": "identityprobe_customer_snapshot",
                    "qualifiedName": "catalogprobe.identityprobe.ancestry.customer_snapshot",
                    "description": "Earlier qualified-name segment asset.",
                },
            ),
        ]
    )
    proposals.append(
        mcp(
            prop,
            "structuredProperties",
            {
                "properties": [
                    {
                        "propertyUrn": PROBE_PROPERTY,
                        "values": [{"string": "catalogprobegold"}],
                        "created": stamp(),
                        "lastModified": stamp(),
                    }
                ]
            },
        )
    )
    # The phrase below is not this whole value, so the case-sensitive keyword
    # term cannot explain it. A stem of the last word matches only .stemmed.
    proposals.append(
        mcp(
            fulltext,
            "structuredProperties",
            {
                "properties": [
                    {
                        "propertyUrn": PROBE_PROPERTY,
                        "values": [{"string": FULLTEXT_PROBE_VALUE}],
                        "created": stamp(),
                        "lastModified": stamp(),
                    }
                ]
            },
        )
    )
    # Business label on an existing long-tail table. The words are not in its name.
    proposals.append(
        mcp(
            dataset_urn("dbt", "calm-pagoda-323403.jaffle_shop.customers"),
            "structuredProperties",
            {
                "properties": [
                    {
                        "propertyUrn": PROBE_PROPERTY,
                        "values": [{"string": "lifetime value tier"}],
                        "created": stamp(),
                        "lastModified": stamp(),
                    }
                ]
            },
        )
    )
    structured_assignments = [
        (
            STRING_OPT_IN_DATASET,
            STRING_OPT_IN_PROPERTY,
            "packstringoptin",
        ),
        (
            URN_OPT_IN_DATASET,
            URN_OPT_IN_PROPERTY,
            "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,packurnoptin,PROD)",
        ),
        (
            BOOSTED_PROPERTY_DATASET,
            BOOSTED_PROPERTY,
            "packboostalpha packboostbravo",
        ),
        (
            string_opt_out,
            STRING_OPT_OUT_PROPERTY,
            "packstringoptout",
        ),
        (
            urn_opt_out,
            URN_OPT_OUT_PROPERTY,
            "urn:li:corpuser:packurnoptout",
        ),
    ]
    for dataset, property_urn, value in structured_assignments:
        proposals.append(
            mcp(
                dataset,
                "structuredProperties",
                {
                    "properties": [
                        {
                            "propertyUrn": property_urn,
                            "values": [{"string": value}],
                            "created": stamp(),
                            "lastModified": stamp(),
                        }
                    ]
                },
            )
        )
    judgments = [
        probe(
            "catalog-exact-name",
            "Catalogprobe Orders Daily",
            exact,
        ),
        probe("catalog-typo", "catalogprobeledgr", typo),
        probe("catalog-synonym", "stg catalogprobeledger", synonym),
        probe("catalog-quoted", '"catalogprobe quoted phrase"', quoted),
        probe("catalog-property", "catalogprobegold", prop),
        {
            "id": "identity-name-qualified-parity",
            "group": "keyword-probe",
            "query": "identityprobe parity",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [
                {"urn": identity_name_only, "relevance": 1},
                {"urn": identity_name_and_qualified, "relevance": 1},
            ],
            "containsInTop": {
                "n": 3,
                "values": [identity_name_only, identity_name_and_qualified],
            },
            "scoreRatioAtMost": {
                "numerator": identity_name_and_qualified,
                "denominator": identity_name_only,
                "max": 1.02,
            },
        },
        {
            "id": "identity-name-id-parity",
            "group": "keyword-probe",
            "query": "identityprobe parity",
            "surfaces": ["keyword"],
            "entityTypes": ["dataFlow"],
            "grades": [
                {"urn": identity_flow_name_only, "relevance": 1},
                {"urn": identity_flow_name_and_id, "relevance": 1},
            ],
            "containsInTop": {
                "n": 2,
                "values": [identity_flow_name_only, identity_flow_name_and_id],
            },
            "scoreRatioAtMost": {
                "numerator": identity_flow_name_and_id,
                "denominator": identity_flow_name_only,
                "max": 1.02,
            },
        },
        {
            "id": "identity-bounded-qualified-path",
            "group": "keyword-probe",
            "query": "analytics.identityprobe_ledger",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": identity_path, "relevance": 1}],
            "rankAbove": {
                "urn": identity_path,
                "above": [identity_path_partial],
            },
        },
        {
            "id": "identity-earlier-qualified-segment",
            "group": "keyword-probe",
            "query": "identityprobe.ancestry",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": identity_earlier_segment, "relevance": 1}],
            "exactTopHit": identity_earlier_segment,
        },
        {
            "id": "structured-property-string-opt-in",
            "group": "structured-property",
            "query": "packstringoptin",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": STRING_OPT_IN_DATASET, "relevance": 1}],
            "exactTopHit": STRING_OPT_IN_DATASET,
        },
        {
            "id": "structured-property-urn-opt-in",
            "group": "structured-property",
            "query": "packurnoptin",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": URN_OPT_IN_DATASET, "relevance": 1}],
            "exactTopHit": URN_OPT_IN_DATASET,
        },
        {
            "id": "structured-property-urn-opt-in-identity",
            "group": "structured-property",
            "query": "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,packurnoptin,PROD)",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": URN_OPT_IN_DATASET, "relevance": 1}],
            "exactTopHit": URN_OPT_IN_DATASET,
        },
        {
            "id": "structured-property-string-opt-out-fulltext",
            "group": "structured-property",
            "query": "packstringoptout",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "expectNoHits": True,
        },
        {
            "id": "structured-property-urn-opt-out-fulltext",
            "group": "structured-property",
            "query": "packurnoptout",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "expectNoHits": True,
        },
        {
            "id": "structured-property-string-opt-out-filter",
            "group": "structured-property",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": string_opt_out, "relevance": 1}],
            "filter": {
                "field": "structuredProperties.packStringFilter",
                "condition": "EQUAL",
                "value": "packstringoptout",
            },
            "exactTopHit": string_opt_out,
        },
        {
            "id": "structured-property-urn-opt-in-filter",
            "group": "structured-property",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": URN_OPT_IN_DATASET, "relevance": 1}],
            "filter": {
                "field": "structuredProperties.packUrnSearch",
                "condition": "EQUAL",
                "value": "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,packurnoptin,PROD)",
            },
            "exactTopHit": URN_OPT_IN_DATASET,
        },
        {
            "id": "structured-property-urn-opt-out-filter",
            "group": "structured-property",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": urn_opt_out, "relevance": 1}],
            "filter": {
                "field": "structuredProperties.packUrnFilter",
                "condition": "EQUAL",
                "value": "urn:li:corpuser:packurnoptout",
            },
            "exactTopHit": urn_opt_out,
        },
        {
            "id": "structured-property-boosted-ranking",
            "group": "structured-property",
            "query": "packboostalpha packboostbravo",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [{"urn": BOOSTED_PROPERTY_DATASET, "relevance": 1}],
            "exactTopHit": BOOSTED_PROPERTY_DATASET,
        },
        fulltext_property_probe(
            "structured-property-fulltext-token", "zephyrical", fulltext
        ),
        fulltext_property_probe(
            "structured-property-fulltext-stem", "plinths", fulltext
        ),
        fulltext_property_probe(
            "structured-property-fulltext-phrase", '"zephyrical quorvane"', fulltext
        ),
        fulltext_property_probe(
            "structured-property-fulltext-case",
            "zephyrical quorvane plinth",
            fulltext,
        ),
    ]
    judgments.extend(
        [
            {
                "id": "description-contain-stacked-token",
                "group": "keyword-probe",
                "query": "*",
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": [{"urn": DESCRIPTION_CONTAIN_DELETED, "relevance": 1}],
                "filter": {
                    "field": "description",
                    "condition": "CONTAIN",
                    "value": "fct_users_deleted",
                },
                "candidateUrns": [
                    DESCRIPTION_CONTAIN_DELETED,
                    DESCRIPTION_CONTAIN_CREATED,
                ],
                "expectedOrder": [DESCRIPTION_CONTAIN_DELETED],
            },
            {
                "id": "shared-token-name",
                "group": "keyword-probe",
                "query": SHARED_TOKEN_QUERY,
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": [
                    {"urn": SHARED_TOKEN_APPLE, "relevance": 1},
                    {"urn": SHARED_TOKEN_BANANA, "relevance": 1},
                ],
                "candidateUrns": [SHARED_TOKEN_APPLE, SHARED_TOKEN_BANANA],
                "rankAbove": {
                    "urn": SHARED_TOKEN_APPLE,
                    "above": [SHARED_TOKEN_BANANA],
                },
            },
            {
                "id": "shared-token-name-quoted",
                "group": "keyword-probe",
                "query": f'"{SHARED_TOKEN_QUERY}"',
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": [{"urn": SHARED_TOKEN_APPLE, "relevance": 1}],
                "candidateUrns": [SHARED_TOKEN_APPLE, SHARED_TOKEN_BANANA],
                "expectedOrder": [SHARED_TOKEN_APPLE],
            },
            {
                "id": "ui-filter-full-names",
                "group": "keyword-probe",
                "query": UI_FILTER_QUERY,
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": [
                    {"urn": UI_FILTER_SOURCE, "relevance": 1},
                    {"urn": UI_FILTER_CLI_SOURCE, "relevance": 1},
                ],
                "candidateUrns": [UI_FILTER_SOURCE, UI_FILTER_CLI_SOURCE],
                "present": [UI_FILTER_SOURCE, UI_FILTER_CLI_SOURCE],
            },
            {
                "id": "ui-filter-shared-token",
                "group": "keyword-probe",
                "query": UI_FILTER_QUERY,
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": [],
                "candidateUrns": [UI_FILTER_STRAY],
                "expectNoHits": True,
            },
            {
                "id": "tag-four-part-name",
                "group": "keyword-probe",
                "query": FOUR_PART_TAG_NAME,
                "surfaces": ["keyword"],
                "entityTypes": ["tag"],
                "grades": [{"urn": FOUR_PART_TAG, "relevance": 1}],
                "candidateUrns": [FOUR_PART_TAG],
                "exactTopHit": FOUR_PART_TAG,
            },
        ]
    )
    proposals.append(
        mcp(
            FOUR_PART_TAG,
            "tagProperties",
            {"name": FOUR_PART_TAG_NAME},
        )
    )
    proposals.extend(sort_probe_entities())
    judgments.extend(sort_judgments())
    proposals.extend(field_probe_entities())
    judgments.extend(field_probe_judgments())
    judgments.extend(autocomplete_judgments())
    return proposals, judgments


def sort_probe_entities() -> list[dict[str, Any]]:
    """Closed set for caller-sort checks. The marker keeps Cranfield out of the order."""
    alpha = dataset_urn("catalogprobe", "sort_alpha")
    bravo = dataset_urn("catalogprobe", "sort_bravo")
    bravo_tie = dataset_urn("catalogprobe", "sort_bravo_tie")
    charlie = dataset_urn("catalogprobe", "sort_charlie")
    chart = "urn:li:chart:(catalogprobe,sort_unmapped)"
    # Same name on bravo and bravo_tie. ESUtils appends urn ascending, so the tie breaks on the URN.
    # Charlie's description repeats the query so a text match ranks it first; name order still starts at alpha.
    rows = [
        (alpha, "Sort Alpha", "Sort probe member."),
        (bravo, "Sort Bravo", "Sort probe member."),
        (bravo_tie, "Sort Bravo", "Sort probe member."),
        (charlie, "Sort Charlie", "Sort probe member sort sort sort."),
    ]
    proposals = [
        mcp(
            urn,
            "datasetProperties",
            {
                "name": name,
                "qualifiedName": f"catalogprobe.{urn.split(',')[1]}",
                "description": description,
            },
        )
        for urn, name, description in rows
    ]
    counts = {alpha: 1.0, bravo: 2.0, bravo_tie: 2.0}
    for urn in (alpha, bravo, bravo_tie, charlie):
        properties = [sort_property(SORT_SET_PROPERTY, {"string": SORT_SET_VALUE})]
        if urn in counts:
            properties.append(
                sort_property(SORT_COUNT_PROPERTY, {"double": counts[urn]})
            )
        proposals.append(mcp(urn, "structuredProperties", {"properties": properties}))
    proposals.append(
        mcp(
            chart,
            "chartInfo",
            {
                "title": "Sort Unmapped",
                "description": "Chart in the sort probe set with no numeric property.",
                "lastModified": change_stamps(),
            },
        )
    )
    proposals.append(
        mcp(
            chart,
            "structuredProperties",
            {
                "properties": [
                    sort_property(SORT_SET_PROPERTY, {"string": SORT_SET_VALUE})
                ]
            },
        )
    )
    return proposals


def sort_property(property_urn: str, value: dict[str, Any]) -> dict[str, Any]:
    return {
        "propertyUrn": property_urn,
        "values": [value],
        "created": stamp(),
        "lastModified": stamp(),
    }


def sort_judgments() -> list[dict[str, Any]]:
    alpha = dataset_urn("catalogprobe", "sort_alpha")
    bravo = dataset_urn("catalogprobe", "sort_bravo")
    bravo_tie = dataset_urn("catalogprobe", "sort_bravo_tie")
    charlie = dataset_urn("catalogprobe", "sort_charlie")
    chart = "urn:li:chart:(catalogprobe,sort_unmapped)"
    # Comma sorts before underscore, so sort_bravo precedes sort_bravo_tie.
    # Ascending name uses the least value. Both Bravo rows share "Sort Bravo", which
    # sorts before the dataset key, so the tie breaks on the URN.
    # Descending name uses the greatest value. The key is also labeled name, and
    # sort_bravo_tie sorts after sort_bravo, so that row comes first.
    name_ascending = [alpha, bravo, bravo_tie, charlie]
    name_descending = [charlie, bravo_tie, bravo, alpha]
    # The dataset with no number is last in both directions. Engine default is _last.
    count_ascending = [alpha, bravo, bravo_tie, charlie]
    count_descending = [bravo, bravo_tie, alpha, charlie]
    # Chart index does not map the dataset-only number. It sorts with the missing row.
    unmapped_ascending = [alpha, bravo, bravo_tie, chart, charlie]
    marker = {
        "field": "structuredProperties.sortProbeSet",
        "condition": "EQUAL",
        "value": SORT_SET_VALUE,
    }
    specs = [
        (
            "sort-name-ascending",
            "sort",
            ["dataset"],
            "name",
            "ASCENDING",
            name_ascending,
        ),
        (
            "sort-name-descending",
            "*",
            ["dataset"],
            "name",
            "DESCENDING",
            name_descending,
        ),
        (
            "sort-count-ascending",
            "*",
            ["dataset"],
            "structuredProperties.sortProbeCount",
            "ASCENDING",
            count_ascending,
        ),
        (
            "sort-count-descending",
            "*",
            ["dataset"],
            "structuredProperties.sortProbeCount",
            "DESCENDING",
            count_descending,
        ),
        (
            "sort-count-unmapped-chart",
            "*",
            ["dataset", "chart"],
            "structuredProperties.sortProbeCount",
            "ASCENDING",
            unmapped_ascending,
        ),
    ]
    judgments = []
    for query_id, query, entity_types, field, order, expected in specs:
        judgments.append(
            {
                "id": query_id,
                "group": "sort",
                "query": query,
                "surfaces": ["keyword"],
                "entityTypes": entity_types,
                "grades": [],
                "filter": marker,
                "sort": {"field": field, "order": order},
                "expectedOrder": expected,
            }
        )
    return judgments


def field_probe_entities() -> list[dict[str, Any]]:
    """One dataset per field. The token is not the dataset name or description."""
    column = dataset_urn("catalogprobe", "fieldprobe_column")
    described = dataset_urn("catalogprobe", "fieldprobe_description")
    tagged = dataset_urn("catalogprobe", "fieldprobe_tag")
    termed = dataset_urn("catalogprobe", "fieldprobe_term")
    contained = dataset_urn("catalogprobe", "fieldprobe_other")
    stemmed = dataset_urn("catalogprobe", "fieldprobe_stem")
    hosts = [
        (column, "Fieldprobe Column Host"),
        (described, "Fieldprobe Description Host"),
        (tagged, "Fieldprobe Tag Host"),
        (termed, "Fieldprobe Term Host"),
        (contained, "Fieldprobe Other Host"),
        (stemmed, "Fieldprobe Stem Host"),
    ]
    proposals = [
        mcp(
            urn,
            "datasetProperties",
            {
                "name": name,
                "qualifiedName": f"catalogprobe.{urn.split(',')[1]}",
                "description": "Field probe host.",
            },
        )
        for urn, name in hosts
    ]
    proposals.append(
        mcp(
            column,
            "schemaMetadata",
            schema_metadata([schema_field(FIELD_PROBE_COLUMN)]),
        )
    )
    proposals.append(
        mcp(
            described,
            "schemaMetadata",
            schema_metadata(
                [schema_field("col_a", description=FIELD_PROBE_DESCRIPTION)]
            ),
        )
    )
    proposals.append(
        mcp(tagged, "globalTags", {"tags": [{"tag": f"urn:li:tag:{FIELD_PROBE_TAG}"}]})
    )
    proposals.append(
        mcp(
            termed,
            "glossaryTerms",
            {
                "auditStamp": stamp(),
                "terms": [{"urn": f"urn:li:glossaryTerm:{FIELD_PROBE_TERM}"}],
            },
        )
    )
    proposals.append(
        mcp(
            contained,
            "container",
            {"container": f"urn:li:container:{FIELD_PROBE_OTHER}"},
        )
    )
    proposals.append(
        mcp(stemmed, "container", {"container": f"urn:li:container:{FIELD_PROBE_STEM}"})
    )
    return proposals


def schema_metadata(fields: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "schemaName": "fieldprobe",
        "platform": PROBE_PLATFORM,
        "version": 0,
        "hash": "fieldprobe",
        "platformSchema": {"com.linkedin.schema.OtherSchema": {"rawSchema": ""}},
        "fields": fields,
        "created": stamp(),
        "lastModified": stamp(),
    }


def schema_field(path: str, description: str | None = None) -> dict[str, Any]:
    field: dict[str, Any] = {
        "fieldPath": path,
        "nativeDataType": "string",
        "nullable": False,
        "recursive": False,
        "type": {"type": {"com.linkedin.schema.StringType": {}}},
    }
    if description is not None:
        field["description"] = description
    return field


def field_probe_judgments() -> list[dict[str, Any]]:
    """Pass or miss is locked to a measured run. Degree fields are not queried."""
    column = dataset_urn("catalogprobe", "fieldprobe_column")
    described = dataset_urn("catalogprobe", "fieldprobe_description")
    tagged = dataset_urn("catalogprobe", "fieldprobe_tag")
    termed = dataset_urn("catalogprobe", "fieldprobe_term")
    contained = dataset_urn("catalogprobe", "fieldprobe_other")
    stemmed = dataset_urn("catalogprobe", "fieldprobe_stem")
    specs: list[tuple[str, str, str, str | None]] = [
        ("field-probe-name-1", FIELD_PROBE_COLUMN, column, None),
        ("field-probe-description-1", FIELD_PROBE_DESCRIPTION, described, None),
        ("field-probe-tag", FIELD_PROBE_TAG, tagged, "tags"),
        ("field-probe-glossary", FIELD_PROBE_TERM, termed, "glossaryTerms"),
        ("field-probe-other", FIELD_PROBE_OTHER, contained, "other"),
        ("field-probe-stemmed", FIELD_PROBE_STEM_QUERY, stemmed, "other.stemmed"),
    ]
    judgments = []
    for query_id, query, urn, matched in specs:
        row: dict[str, Any] = {
            "id": query_id,
            "group": "field-probe",
            "query": query,
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
        }
        if matched is None:
            row["expectNoHits"] = True
        else:
            row["exactTopHit"] = urn
            row["matchedFieldContains"] = {"value": matched, "hits": 1}
        judgments.append(row)
    return judgments


def autocomplete_judgments() -> list[dict[str, Any]]:
    """Pass/fail prefixes. These stay out of both nDCG floors."""
    return [
        {
            "id": "autocomplete-dataset-two-char",
            "group": "autocomplete",
            "query": "zz",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "expectedUrns": [AUTOCOMPLETE_DATASET],
            "expectedSuggestion": AUTOCOMPLETE_NAME,
        },
        {
            "id": "autocomplete-corpuser-one-char",
            "group": "autocomplete",
            "query": "r",
            "surfaces": ["keyword"],
            "entityTypes": ["corpuser"],
            "grades": [],
            "expectedUrns": [
                "urn:li:corpuser:rankOwner",
                "urn:li:corpuser:rankOther",
            ],
        },
        {
            "id": "autocomplete-dataset-miss",
            "group": "autocomplete",
            "query": "qxnomatch",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "expectedUrns": [],
        },
        {
            "id": "autocomplete-phrase-not-reordered",
            "group": "autocomplete",
            "query": PHRASE_AUTOCOMPLETE_QUERY,
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "expectedUrns": [PHRASE_AUTOCOMPLETE_DATASET],
            "absentUrns": [REORDERED_AUTOCOMPLETE_DATASET],
        },
    ]


def interactive_ranking_probes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    users = {
        "rankOwner": "urn:li:corpuser:rankOwner",
        "rankOther": "urn:li:corpuser:rankOther",
    }
    groups = {
        "rankTeam": "urn:li:corpGroup:rankTeam",
        "rankOtherTeam": "urn:li:corpGroup:rankOtherTeam",
    }
    datasets = {
        name: dataset_urn("ranking", name)
        for name in (
            "owner_rank_owner",
            "owner_rank_other",
            "group_rank_team",
            "group_rank_other_team",
            "described",
            "bare",
            "usage_high",
            "usage_low",
        )
    }
    proposals: list[dict[str, Any]] = []

    for username, urn in users.items():
        proposals.append(
            mcp(
                urn,
                "corpUserInfo",
                {"active": True, "displayName": username},
            )
        )
    for group_name, urn in groups.items():
        proposals.append(
            mcp(
                urn,
                "corpGroupInfo",
                {
                    "displayName": group_name,
                    "admins": [],
                    "members": [],
                    "groups": [],
                },
            )
        )
    proposals.extend(
        [
            mcp(
                users["rankOwner"],
                "groupMembership",
                {"groups": [groups["rankTeam"]]},
            ),
            mcp(
                users["rankOther"],
                "groupMembership",
                {"groups": [groups["rankOtherTeam"]]},
            ),
        ]
    )

    for name, urn in datasets.items():
        properties: dict[str, Any] = {"name": name}
        if name == "described":
            properties["description"] = "A documented asset"
        proposals.append(mcp(urn, "datasetProperties", properties))

    def ownership(owner: str) -> dict[str, Any]:
        return {
            "owners": [{"owner": owner, "type": "TECHNICAL_OWNER"}],
            "lastModified": {"time": 0, "actor": users["rankOwner"]},
        }

    proposals.extend(
        [
            mcp(
                datasets["owner_rank_owner"],
                "ownership",
                ownership(users["rankOwner"]),
            ),
            mcp(
                datasets["owner_rank_other"],
                "ownership",
                ownership(users["rankOther"]),
            ),
            mcp(
                datasets["group_rank_team"],
                "ownership",
                ownership(groups["rankTeam"]),
            ),
            mcp(
                datasets["group_rank_other_team"],
                "ownership",
                ownership(groups["rankOtherTeam"]),
            ),
            mcp(
                datasets["usage_high"],
                "usageFeatures",
                {"queryCountPercentileLast30Days": 100},
            ),
            mcp(
                datasets["usage_low"],
                "usageFeatures",
                {"queryCountPercentileLast30Days": 0},
            ),
        ]
    )

    def judgment(
        judgment_id: str,
        viewer: str,
        viewer_groups: list[str],
        preferred: str,
        other: str,
    ) -> dict[str, Any]:
        preferred_urn = datasets[preferred]
        return {
            "id": judgment_id,
            "group": "keyword-probe",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "viewerUrn": viewer,
            "viewerGroups": viewer_groups,
            "candidateUrns": [preferred_urn, datasets[other]],
            "grades": [{"urn": preferred_urn, "relevance": 1}],
            "exactTopHit": preferred_urn,
        }

    judgments = [
        judgment(
            "interactive-list-personal-owner",
            users["rankOwner"],
            [groups["rankTeam"]],
            "owner_rank_owner",
            "owner_rank_other",
        ),
        judgment(
            "interactive-list-personal-owner-other-viewer",
            users["rankOther"],
            [groups["rankOtherTeam"]],
            "owner_rank_other",
            "owner_rank_owner",
        ),
        judgment(
            "interactive-list-group-owner",
            users["rankOwner"],
            [groups["rankTeam"]],
            "group_rank_team",
            "group_rank_other_team",
        ),
        judgment(
            "interactive-list-group-owner-other-viewer",
            users["rankOther"],
            [groups["rankOtherTeam"]],
            "group_rank_other_team",
            "group_rank_team",
        ),
        judgment(
            "interactive-list-catalog-completeness",
            users["rankOwner"],
            [groups["rankTeam"]],
            "described",
            "bare",
        ),
        judgment(
            "interactive-list-usage-percentile",
            users["rankOwner"],
            [groups["rankTeam"]],
            "usage_high",
            "usage_low",
        ),
    ]
    return proposals, judgments


def catalog_query(
    query_id: str, query: str, grades: list[tuple[str, int]]
) -> dict[str, Any]:
    """One long-tail catalog query.

    Relevance uses the Cranfield gain scale: 4 is the asset whose name, title, or
    description is the query; 3 is that asset on another platform or a close
    variant; 2 is a related asset a user would still open; 1 is a neighbor.
    """
    if query_id.startswith("longtail-") and not query_id.startswith(
        "longtail-ecommerce-"
    ):
        query_id = "longtail-ecommerce-" + query_id[len("longtail-") :]
    return {
        "id": query_id,
        "group": "longtail-ecommerce",
        "query": query,
        "surfaces": ["keyword"],
        "entityTypes": KEYWORD_ENTITY_TYPES,
        "grades": [{"urn": urn, "relevance": relevance} for urn, relevance in grades],
    }


def fulltext_property_probe(query_id: str, query: str, urn: str) -> dict[str, Any]:
    return {
        "id": query_id,
        "group": "structured-property",
        "query": query,
        "surfaces": ["keyword"],
        "entityTypes": ["dataset"],
        "grades": [{"urn": urn, "relevance": 1}],
        "exactTopHit": urn,
        "matchedFieldContains": {"value": FULLTEXT_PROBE_FIELD, "hits": 1},
    }


def exact_id_probes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """A dataset id equal to the query, with no stored name, against partial ids.

    The partials carry a description and an owner or a tag. Those signals outrank
    a bare id when every id overlap is the same tier.
    """
    exact = dataset_urn("packid", "idrankprobe ledger")
    orders = dataset_urn("packid", "idrankprobe_orders")
    snapshot = dataset_urn("packid", "ledger_snapshot")
    steward = "urn:li:corpuser:packsteward"
    proposals = [
        mcp(exact, "datasetProperties", {"created": stamp()}),
        mcp(
            orders,
            "datasetProperties",
            {
                "name": "Orders fact",
                "description": "Column notes for a documented table.",
            },
        ),
        mcp(orders, "globalTags", {"tags": [{"tag": "urn:li:tag:packnote"}]}),
        mcp(
            snapshot,
            "datasetProperties",
            {
                "name": "Snapshot table",
                "description": "Column notes for a second documented table.",
            },
        ),
        mcp(
            snapshot,
            "ownership",
            {
                "owners": [{"owner": steward, "type": "TECHNICAL_OWNER"}],
                "lastModified": {"time": 0, "actor": steward},
            },
        ),
    ]
    return proposals, [probe("exact-dataset-id", "idrankprobe ledger", exact)]


def email_lookup_probes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Corpuser email lookup. The address lives only on corpUserInfo.email.

    The full address is an exact keyword match. The local part is a partial
    email: a one-token display name stays first, and the address stays above a
    long display name that only contains the other token.
    """
    address = "mailbox.lookup@search-quality.test"
    target = "urn:li:corpuser:packaddressee"
    name_match = "urn:li:corpuser:packtextmatch"
    weaker = "urn:li:corpuser:packlookupnote"
    proposals = [
        mcp(
            target,
            "corpUserInfo",
            {
                "active": True,
                "displayName": "Catalog Steward",
                "email": address,
            },
        ),
        mcp(
            name_match,
            "corpUserInfo",
            {"active": True, "displayName": "Mailbox"},
        ),
        mcp(
            weaker,
            "corpUserInfo",
            {
                "active": True,
                "displayName": (
                    "Runbook editor keeps notes about the quarterly operations "
                    "review and the lookup step sits among many other catalog "
                    "procedures that the editor records for the team during "
                    "planning and follow up meetings across the year"
                ),
            },
        ),
    ]
    return proposals, [
        {
            "id": "corpuser-email-address",
            "group": "keyword-probe",
            "query": address,
            "surfaces": ["keyword"],
            "entityTypes": ["corpuser"],
            "grades": [{"urn": target, "relevance": 1}],
            "exactTopHit": target,
        },
        {
            "id": "corpuser-email-local",
            "group": "keyword-probe",
            "query": "mailbox.lookup",
            "surfaces": ["keyword"],
            "entityTypes": ["corpuser"],
            "grades": [{"urn": target, "relevance": 1}],
            "exactTopHit": name_match,
            "rankAbove": {"urn": target, "above": [weaker]},
        },
    ]


def probe(query_id: str, query: str, urn: str) -> dict[str, Any]:
    return {
        "id": query_id,
        "group": "keyword-probe",
        "query": query,
        "surfaces": ["keyword"],
        "entityTypes": ["dataset"],
        "grades": [{"urn": urn, "relevance": 1}],
        "exactTopHit": urn,
    }


FUZZY_PROBE_SHARD = "11-fuzzy-probes.json"


def fuzzy_probes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Typo, identifier and short-word probes for the fuzzy recovery rung.

    Every token is invented, and the URN keys carry no token, so a hit comes only from the
    field a probe isolates. A query of four or more tokens skips the light rung, so the long
    probes also cover the rung that runs before fuzzy matching.
    """
    platform = "catalogprobe"

    def asset(key: str) -> str:
        return dataset_urn(platform, f"fuzzprobe.{key}")

    def props(urn: str, name: str, description: str) -> dict:
        return mcp(urn, "datasetProperties", {"name": name, "description": description})

    def check(
        query_id: str, query: str, entity_type: str = "dataset", **conditions: Any
    ) -> dict[str, Any]:
        return {
            "id": f"fuzzy-{query_id}",
            "group": "keyword-probe",
            "query": query,
            "surfaces": ["keyword"],
            "entityTypes": [entity_type],
            "grades": [],
            **conditions,
        }

    short_one = asset("short_one")
    short_two = asset("short_two")
    long_all = asset("long_all")
    long_hit = asset("long_hit")
    long_typo_only = asset("long_typo_only")
    delimited = asset("delimited")
    acronym = asset("acronym")
    flow = f"urn:li:dataFlow:({platform},quillbarrow,prod)"
    proposals = [
        props(short_one, "Zorvelith", "Fuzzprobe asset."),
        props(short_two, "Quendorix", "Fuzzprobe asset."),
        props(long_all, "Plorvane Dundrikel Sastomir Wexelburn", "Fuzzprobe asset."),
        props(long_hit, "Corvantle Ismerald Thrunbeck Ulvarine", "Fuzzprobe asset."),
        props(long_typo_only, "Fuzzprobe Registry", "Ulvarine entries."),
        props(delimited, "Dorwenic", "Fuzzprobe asset."),
        props(acronym, "Qzvk", "Fuzzprobe asset."),
        mcp(
            flow,
            "dataFlowInfo",
            {"name": "Fuzzprobe Flow", "description": "Fuzzprobe flow."},
        ),
    ]
    judgments = [
        # Light finds nothing, so the fuzzy rung serves a one-edit and a two-edit typo.
        check("name-one-edit", "zorvelitk", exactTopHit=short_one),
        check("name-two-edits", "qeundorik", exactTopHit=short_two),
        # No word of the query matches exactly, so only fuzzy matching can find the asset.
        check(
            "long-every-word-typo",
            "plorvaen dundrikle sastomor wexelbrun",
            exactTopHit=long_all,
        ),
        # Three words hit exactly. The asset that holds only the fourth, mistyped, word is
        # found by fuzzy matching alone. A long query runs without fuzzy matching first and
        # keeps that result when it finds a hit, so that asset is not returned beside the
        # exact one. This probe pins the trade: the exact hit leads, and fuzzy matching is
        # reserved for a query that finds nothing.
        check(
            "long-typo-beside-hits",
            "corvantle ismerald thrunbeck ulvrine",
            expectedOrder=[long_hit],
        ),
        check("id-typo", "quilbarrow", entity_type="dataFlow", present=[flow]),
        # A typo joined to a short suffix reaches the name. Four delimited words or a long
        # digit run do not, and neither does a four-letter word.
        check("delimited-suffix", "dorwenik_zq", exactTopHit=delimited),
        check("delimited-four-words", "dorwenik_zq_xj_wv", expectNoHits=True),
        check("delimited-digit-run", "dorwenik_20240101", expectNoHits=True),
        check("short-acronym", "qzvj", expectNoHits=True),
    ]
    return proposals, judgments


def semantic_documents() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    docs = [
        (
            "semantic-getting-started",
            "Getting Started with DataHub",
            "guide",
            """Getting Started with DataHub

Introduction
DataHub is a modern data catalog designed to help you discover, understand, and trust your data.

Quick Start
1. Navigate to the DataHub UI
2. Use the search bar to find datasets
3. Explore metadata, lineage, and documentation

Key Features
- Search: Find data assets across your organization
- Lineage: Understand data dependencies and flow
- Documentation: Add and view rich documentation
- Governance: Manage access and policies
""",
        ),
        (
            "semantic-access-request",
            "Data Access Request Process",
            "process",
            """Data Access Request Process

Overview
This document describes how to request access to data assets in our data platform.

Access Levels

Read Access
- View data in dashboards and reports
- Run queries on approved datasets

Write Access
- Modify existing records
- Requires additional approval

Request Steps
1. Identify the dataset you need access to
2. Submit a request through the data portal
3. Wait for owner approval (typically 24-48 hours)
4. Access will be granted automatically upon approval
""",
        ),
        (
            "semantic-churn",
            "Machine Learning Model: Churn Prediction",
            "model",
            """Churn Prediction Model

Model Overview
This model predicts the probability of customer churn within the next 30 days.

Features
- Days since last login
- Purchase frequency
- Support ticket count

Performance Metrics
- AUC-ROC: 0.87
- Precision: 0.82
- F1 Score: 0.80
""",
        ),
    ]
    proposals = []
    urns = []
    for doc_id, title, sub_type, text in docs:
        urn = f"urn:li:document:{doc_id}"
        urns.append(urn)
        proposals.append(
            mcp(
                urn,
                "documentInfo",
                {
                    "title": title,
                    "status": {"state": "PUBLISHED"},
                    "contents": {"text": text},
                    "created": stamp(),
                    "lastModified": stamp(),
                    "customProperties": {"subType": sub_type},
                },
            )
        )
        proposals.append(mcp(urn, "subTypes", {"typeNames": [sub_type]}))
    judgment = {
        "id": "semantic-access-request",
        "group": "semantic-probe",
        "query": "how to request data access permissions",
        "surfaces": ["semantic"],
        "entityTypes": ["document"],
        "grades": [{"urn": urn, "relevance": 1} for urn in urns],
        "rankAbove": {"urn": urns[1], "above": [urns[0], urns[2]]},
        "documents": [
            {"urn": urn, "title": title, "text": text, "subType": sub_type}
            for (urn, (_doc_id, title, sub_type, text)) in zip(urns, docs, strict=True)
        ],
    }
    return proposals, judgment


def longtail_judgments() -> list[dict[str, Any]]:
    """Catalog searches over the long-tail entities in this datapack."""
    orders = [
        dataset_urn("bigquery", "calm-pagoda-323403.jaffle_shop.orders"),
        dataset_urn("dbt", "calm-pagoda-323403.jaffle_shop.orders"),
        dataset_urn("postgres", "calm-pagoda-323403.jaffle_shop.orders"),
    ]
    customers = [
        dataset_urn("bigquery", "calm-pagoda-323403.jaffle_shop.customers"),
        dataset_urn("dbt", "calm-pagoda-323403.jaffle_shop.customers"),
        dataset_urn("postgres", "calm-pagoda-323403.jaffle_shop.customers"),
    ]
    monthly_dashboard = "urn:li:dashboard:(looker,dashboards.15)"
    monthly_ytd = "urn:li:dashboard:(looker,dashboards.34)"
    monthly_explore = dataset_urn(
        "looker", "long_tail_companions.explore.monthly_adoption_projection"
    )
    monthly_view = dataset_urn(
        "looker", "long_tail_companions.view.monthly_adoption_projection"
    )
    monthly_table = dataset_urn(
        "snowflake", "long_tail_companions.finance.monthly_adoption_projection"
    )
    monthly_charts = [
        "urn:li:chart:(looker,dashboard_elements.97)",
        "urn:li:chart:(looker,dashboard_elements.163)",
    ]
    shipping = [
        "urn:li:dashboard:(looker,dashboards.5)",
        "urn:li:dashboard:(looker,dashboards.thelook::shipping_logistics__operations_overview)",
    ]
    adoptions = [
        dataset_urn("dbt", "long_tail_companions.adoption.adoptions"),
        dataset_urn("snowflake", "long_tail_companions.adoption.adoptions"),
    ]
    repeat_charts = [
        "urn:li:chart:(looker,dashboard_elements.10)",
        "urn:li:chart:(looker,dashboard_elements.651bfaac0ef25b45d1d5931e8bb6a8b7)",
    ]
    business_pulse = [
        "urn:li:dashboard:(looker,dashboards.1)",
        "urn:li:dashboard:(looker,dashboards.thelook::business_pulse)",
    ]
    dogs = [
        dataset_urn("dbt", "long_tail_companions.analytics.dogs_in_movies"),
        dataset_urn("snowflake", "long_tail_companions.analytics.dogs_in_movies"),
    ]
    pet_grades = PET_PROFILE_GRADES
    # The column path is identical on all three platforms and has no field
    # description. BigQuery's missing dataset description applies only to
    # description_grades.
    column_grades = [
        (customers[0], 4),
        (customers[1], 4),
        (customers[2], 4),
    ]
    description_grades = [
        (customers[0], 2),
        (customers[1], 4),
        (customers[2], 4),
    ]
    jaffle_tables = orders + customers
    jaffle_container = "urn:li:container:348c96555971d3f5c1ffd7dd2e7446cb"
    adoptable_charts = [
        "urn:li:chart:(looker,dashboard_elements.126)",
        "urn:li:chart:(looker,dashboard_elements.88)",
    ]
    returns = [
        "urn:li:dashboard:(looker,dashboards.21)",
        "urn:li:dashboard:(looker,dashboards.33)",
    ]
    return [
        catalog_query("longtail-pet-profiles", "pet profiles", pet_grades),
        catalog_query(
            "longtail-qualified-orders",
            "jaffle_shop.orders",
            [(urn, 4) for urn in orders],
        ),
        catalog_query(
            "longtail-lifetime-value",
            "customer lifetime value",
            column_grades,
        ),
        catalog_query(
            "longtail-customer-description",
            "basic information about a customer",
            description_grades,
        ),
        catalog_query(
            "longtail-monthly-adoption",
            "monthly adoption projection",
            [
                (monthly_dashboard, 4),
                (monthly_ytd, 3),
                (monthly_explore, 4),
                (monthly_view, 3),
                (monthly_table, 3),
                (monthly_charts[0], 4),
                (monthly_charts[1], 4),
            ],
        ),
        catalog_query(
            "longtail-shipping",
            "shipping and logistics overview",
            [(urn, 4) for urn in shipping],
        ),
        catalog_query(
            "longtail-pet-adoptions-domain",
            "pet adoptions",
            [
                ("urn:li:domain:094dc54b-0ebc-40a6-a4cf-e1b75e8b8089", 4),
                ("urn:li:dashboard:(looker,dashboards.19)", 2),
                (adoptions[0], 2),
                (adoptions[1], 2),
            ],
        ),
        catalog_query(
            "longtail-repeat-purchase",
            "30 day repeat purchase rate",
            [(urn, 4) for urn in repeat_charts]
            + [(urn, 2) for urn in business_pulse]
            + [
                (
                    dataset_urn("looker", "thelook.explore.order_items"),
                    1,
                )
            ],
        ),
        catalog_query(
            "longtail-dogs-in-movies",
            "dogs in movies",
            [(urn, 4) for urn in dogs],
        ),
        catalog_query(
            "longtail-return-window",
            "items returned within 30 days",
            [(urn, 4) for urn in returns],
        ),
        catalog_query("longtail-identifier", "pet_profiles", pet_grades),
        catalog_query(
            "longtail-column-identifier",
            "customer_lifetime_value",
            column_grades,
        ),
        catalog_query(
            "longtail-pii-tag",
            "pii",
            [
                ("urn:li:tag:pii", 4),
                (customers[1], 2),
                (customers[2], 2),
            ],
        ),
        catalog_query(
            "longtail-campaign-dashboard",
            "campaign driven adoptions",
            [("urn:li:dashboard:(looker,dashboards.20)", 4)],
        ),
        catalog_query(
            "longtail-duplicate-charts",
            "adoptable pets by region",
            [(urn, 4) for urn in adoptable_charts],
        ),
        catalog_query(
            "longtail-schema-name",
            "jaffle shop",
            [(jaffle_container, 4)] + [(urn, 2) for urn in jaffle_tables],
        ),
        catalog_query(
            "longtail-quoted-title",
            '"Shipping Logistics"',
            [(urn, 4) for urn in shipping],
        ),
        catalog_query("longtail-case", "PET PROFILES", pet_grades),
        catalog_query("longtail-quoted-identifier", '"pet_profiles"', pet_grades),
        catalog_query(
            "longtail-quoted-description",
            '"basic information about a customer"',
            description_grades,
        ),
        catalog_query(
            "longtail-typo",
            "dogs_in_movis",
            [(urn, 4) for urn in dogs],
        ),
        catalog_query(
            "longtail-column-prefix",
            "customer_lifetime",
            column_grades,
        ),
        catalog_query(
            "longtail-extra-token",
            "pet profiles watercolor",
            pet_grades,
        ),
        catalog_query(
            "longtail-business-label",
            "lifetime value tier",
            [(customers[1], 4)],
        ),
        catalog_query(
            "longtail-structured-property-string",
            "packstringoptin",
            [(STRING_OPT_IN_DATASET, 4)],
        ),
        catalog_query(
            "longtail-structured-property-urn",
            "packurnoptin",
            [(URN_OPT_IN_DATASET, 4)],
        ),
        catalog_query(
            "longtail-structured-property-boost",
            "packboostalpha packboostbravo",
            [
                (BOOSTED_PROPERTY_DATASET, 4),
                (dataset_urn("catalogprobe", "boosted_description_asset"), 2),
            ],
        ),
    ]


def ranking_judgments() -> list[dict[str, Any]]:
    pet_profiles = [
        dataset_urn("dbt", "long_tail_companions.adoption.pet_profiles"),
        dataset_urn("snowflake", "long_tail_companions.adoption.pet_profiles"),
    ]
    pet_profile_tables = [
        "dbt,long_tail_companions.adoption.pet_profiles",
        "mongodb,adoption.pet_profiles",
        "snowflake,long_tail_companions.adoption.pet_profiles",
    ]
    return [
        {
            "id": "ranking-pet-profiles",
            "group": "keyword-probe",
            "query": "pet profiles",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [
                {"urn": urn, "relevance": relevance}
                for urn, relevance in [
                    *PET_PROFILE_GRADES,
                    (PET_PROFILE_DEEP_DIVE, 1),
                ]
            ],
            # The plural query puts a table named pet_profiles first. The
            # "Pet Profile" and "Pet Profile Deep Dive" dashboards match the
            # phrase too and may sit between the tables, so the three
            # exact-name tables only have to fill the top 5 with them.
            "orderedContains": ["pet_profiles"],
            "containsInTop": {"n": 5, "values": pet_profile_tables},
        },
        {
            "id": "ranking-pet-profile",
            "group": "keyword-probe",
            "query": "pet profile",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [{"urn": urn, "relevance": 1} for urn in pet_profiles],
            # Looker dashboards.14 ("Pet Profile") and dashboards.30 ("Pet Profile
            # Deep Dive") can occupy slots ahead of the tables. Both pet_profiles
            # tables still have to appear in the top 5, in either order.
            "containsInTop": {"n": 5, "values": ["pet_profiles", "pet_profiles"]},
        },
        {
            "id": "ranking-return-rate",
            "group": "keyword-probe",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "filter": {
                "field": "glossaryTerms_1",
                "condition": "EQUAL",
                "value": "urn:li:glossaryTerm:Ecommerce.ReturnRate",
            },
            "present": [
                "dbt,long_tail_companions.adoption.pet_profiles",
                "looker,thelook.explore.order_items",
                "snowflake,long_tail_companions.analytics.b2c_ecommerce",
            ],
        },
        {
            "id": "ranking-partial-pet-details",
            "group": "keyword-probe",
            "query": "analytics.pet_details",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [
                {
                    "urn": dataset_urn(
                        "snowflake", "long_tail_companions.analytics.pet_details"
                    ),
                    "relevance": 2,
                },
                {
                    "urn": dataset_urn(
                        "dbt", "long_tail_companions.analytics.pet_details"
                    ),
                    "relevance": 1,
                },
            ],
            # Snowflake qualifiedName is long_tail_companions.analytics.pet_details.
            # The dbt copy's name is only pet_details and it has no qualified name,
            # which is why Snowflake is graded 2 and dbt is graded 1. The dbt and
            # Snowflake order_details siblings are the same table and can tie ahead
            # of pet_details, so this probe does not pin a first hit. The dbt
            # pet_details copy must remain in the top five. The Looker namesake
            # long_tail_companions.view.pet_details has no analytics segment and
            # is not promoted.
            "containsInTop": {
                "n": 5,
                "values": ["dbt,long_tail_companions.analytics.pet_details"],
            },
        },
        {
            "id": "ranking-collaborative-actionitems",
            "group": "keyword-probe",
            "query": "collaborative actionitems",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [],
            "orderedContains": [
                "collaborative_actionitems,",
                "collaborative_actionitems_old",
            ],
        },
        {
            "id": "ranking-customer-orders",
            "group": "keyword-probe",
            "query": "customer orders",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [],
            "orderedContains": ["customer_orders,"],
            "scoresStrictlyDescending": True,
        },
        {
            "id": "ranking-row-count",
            "group": "keyword-probe",
            "query": "*",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [
                {
                    "urn": dataset_urn(
                        "dbt", "long_tail_companions.analytics.dogs_in_movies"
                    ),
                    "relevance": 1,
                }
            ],
            "filter": {"field": "rowCount", "condition": "EQUAL", "value": "68"},
            "exactTopHit": dataset_urn(
                "dbt", "long_tail_companions.analytics.dogs_in_movies"
            ),
        },
        {
            "id": "ranking-lineage-pet-profiles",
            "group": "keyword-probe",
            "query": "pet profiles",
            "surfaces": ["lineage"],
            "entityTypes": ["dataset"],
            "candidateUrns": pet_profiles,
            "grades": [{"urn": urn, "relevance": 1} for urn in pet_profiles],
            "orderedContains": ["pet_profiles"],
        },
        {
            "id": "ranking-pet-profiles-identifier",
            "group": "keyword-probe",
            "query": "pet_profiles",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [{"urn": urn, "relevance": 1} for urn in pet_profiles],
            "orderedContains": ["pet_profiles"],
            "present": [
                "dbt,long_tail_companions.adoption.pet_profiles",
                "snowflake,long_tail_companions.adoption.pet_profiles",
            ],
        },
        {
            "id": "ranking-pet-profiles-case",
            "group": "keyword-probe",
            "query": "PET PROFILES",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [{"urn": urn, "relevance": 1} for urn in pet_profiles],
            "orderedContains": ["pet_profiles"],
        },
        {
            "id": "ranking-pet-profiles-quoted",
            "group": "keyword-probe",
            "query": '"pet_profiles"',
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [
                {"urn": urn, "relevance": relevance}
                for urn, relevance in PET_PROFILE_GRADES
                if urn != PET_PROFILE_DASHBOARD
            ],
            # Only the three tables are named exactly pet_profiles. The Pet
            # Adoptions domain that owns them can still lead on entity weight,
            # so the tables have to fill the top 4 behind at most one other hit.
            "containsInTop": {"n": 4, "values": pet_profile_tables},
        },
        {
            "id": "ranking-pii",
            "group": "keyword-probe",
            "query": "pii",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [{"urn": "urn:li:tag:pii", "relevance": 1}],
            "exactTopHit": "urn:li:tag:pii",
        },
        {
            "id": "ranking-campaign-adoptions",
            "group": "keyword-probe",
            "query": "campaign driven adoptions",
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [
                {
                    "urn": "urn:li:dashboard:(looker,dashboards.20)",
                    "relevance": 1,
                }
            ],
            "exactTopHit": "urn:li:dashboard:(looker,dashboards.20)",
        },
        {
            "id": "ranking-shipping-quoted",
            "group": "keyword-probe",
            "query": '"Shipping Logistics"',
            "surfaces": ["keyword"],
            "entityTypes": KEYWORD_ENTITY_TYPES,
            "grades": [
                {"urn": "urn:li:dashboard:(looker,dashboards.5)", "relevance": 1}
            ],
            "exactTopHit": "urn:li:dashboard:(looker,dashboards.5)",
        },
    ]


def write_json(path: Path, payload: Any) -> None:
    path.write_text(json.dumps(payload, separators=(",", ":"), sort_keys=True) + "\n")


def write_catalog(path: Path, proposals: list[dict[str, Any]]) -> None:
    # Leave record key order alone. Sorting would rewrite the committed catalog.
    path.write_text(json.dumps(proposals, separators=(",", ":")) + "\n")


def take_property_definitions(
    directory: Path, proposals: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Definitions found in a catalog shard, or the ones already moved."""
    found = [
        proposal
        for proposal in proposals
        if proposal["aspectName"] == "propertyDefinition"
    ]
    if not found:
        path = directory / "01-definitions.json"
        if path.is_file():
            found = [
                proposal
                for proposal in json.loads(path.read_text())
                if proposal["aspectName"] == "propertyDefinition"
                and proposal["entityUrn"] in IMPORTED_PROPERTY_URNS
            ]
    order = {urn: index for index, urn in enumerate(IMPORTED_PROPERTY_URNS)}
    return sorted(
        found, key=lambda proposal: order.get(proposal["entityUrn"], len(order))
    )


def without_property_definitions(
    proposals: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    return [
        proposal
        for proposal in proposals
        if proposal["aspectName"] != "propertyDefinition"
    ]


def platform_name(urn: str) -> str | None:
    marker = "urn:li:dataPlatform:"
    if marker in urn:
        return urn.split(marker, 1)[1].split(",", 1)[0].rstrip(")")
    for entity in ("chart", "dashboard"):
        prefix = f"urn:li:{entity}:("
        if urn.startswith(prefix) and urn.endswith(")"):
            return urn[len(prefix) : -1].split(",", 1)[0]
    return None


def load_mcps(directory: Path) -> dict[str, list[dict[str, Any]]]:
    index = json.loads((directory / "index.json").read_text())
    loaded = {}
    for entry in index["files"]:
        path = entry["path"] if isinstance(entry, dict) else entry
        loaded[path] = json.loads((directory / path).read_text())
    return loaded


def iter_searchable_text(payload: Any) -> Iterable[str]:
    if isinstance(payload, dict):
        for key, value in payload.items():
            if key in SEARCHABLE_TEXT_FIELDS and isinstance(value, str):
                yield value
            else:
                yield from iter_searchable_text(value)
    elif isinstance(payload, list):
        for item in payload:
            yield from iter_searchable_text(item)


def assert_fulltext_probe_tokens_absent(
    loaded: dict[str, list[dict[str, Any]]],
) -> None:
    """Probe tokens must not appear in a name or description.

    Name fields outrank a structured property, so a shared word would make
    exactTopHit a name hit and the light rung would stop there.
    """
    for path, proposals in loaded.items():
        for proposal in proposals:
            payload = proposal.get("aspect", {}).get("json")
            for text in iter_searchable_text(payload):
                folded = text.casefold()
                for token in FULLTEXT_PROBE_TOKENS:
                    if token not in folded:
                        continue
                    raise AssertionError(
                        f"{token} appears in {path} {proposal.get('aspectName')} "
                        f"on {proposal.get('entityUrn')}"
                    )


def validate_judgments(judgments: dict[str, Any], seen: set[str]) -> None:
    allowed_groups = {
        "benchmark",
        "keyword-probe",
        "semantic-probe",
        "longtail-ecommerce",
        "entity-boost",
        "entity-search",
        "structured-property",
        "sort",
        "field-probe",
        "autocomplete",
        "quickstart-search",
    }
    allowed_surfaces = {"keyword", "semantic", "hybrid", "lineage"}
    for judgment in judgments["judgments"]:
        if judgment["group"] not in allowed_groups:
            raise AssertionError(f"Unknown group {judgment['group']}")
        surfaces = set(judgment["surfaces"])
        if not surfaces <= allowed_surfaces:
            raise AssertionError(f"Unknown surface on {judgment['id']}")
        if judgment["group"] == "benchmark" and surfaces & {"semantic", "hybrid"}:
            raise AssertionError(
                f"Benchmark query {judgment['id']} is not keyword-only"
            )
        for grade in judgment.get("grades") or []:
            if not isinstance(grade["relevance"], int):
                raise AssertionError(f"Malformed grade on {judgment['id']}")
            if grade["urn"] not in seen:
                raise AssertionError(
                    f"Judgment {judgment['id']} references unloaded {grade['urn']}"
                )
        for urn in judgment.get("candidateUrns") or []:
            if urn not in seen:
                raise AssertionError(f"Candidate {urn} is not in the pack")
        exact = judgment.get("exactTopHit")
        if exact and exact not in seen:
            raise AssertionError(f"Top hit {exact} is not in the pack")
        for urn in judgment.get("expectedOrder") or []:
            if urn not in seen:
                raise AssertionError(
                    f"Judgment {judgment['id']} expects unloaded {urn}"
                )
        assert_probe_judgment(judgment, seen)


def assert_probe_judgment(judgment: dict[str, Any], seen: set[str]) -> None:
    """Pass/fail groups stay out of the nDCG floors and name every expected URN."""
    if judgment["group"] == "sort":
        if judgment.get("grades"):
            raise AssertionError(f"{judgment['id']} must not carry nDCG grades")
        order = (judgment.get("sort") or {}).get("order")
        if order not in {"ASCENDING", "DESCENDING"}:
            raise AssertionError(f"{judgment['id']} has no sort order")
        if not judgment.get("expectedOrder"):
            raise AssertionError(f"{judgment['id']} has no expected order")
    if judgment["group"] == "autocomplete":
        if judgment.get("grades"):
            raise AssertionError(f"{judgment['id']} must not carry nDCG grades")
        expected = judgment.get("expectedUrns")
        if not isinstance(expected, list):
            raise AssertionError(f"{judgment['id']} has no expected URN list")
        for urn in expected:
            if urn not in seen:
                raise AssertionError(
                    f"Judgment {judgment['id']} expects unloaded {urn}"
                )
        for urn in judgment.get("absentUrns") or []:
            if urn not in seen:
                raise AssertionError(
                    f"Judgment {judgment['id']} excludes unloaded {urn}"
                )
    if judgment["group"] == "field-probe":
        if judgment.get("grades"):
            raise AssertionError(f"{judgment['id']} must not carry nDCG grades")
        has_hit = bool(judgment.get("exactTopHit"))
        no_hits = bool(judgment.get("expectNoHits"))
        if has_hit == no_hits:
            raise AssertionError(f"{judgment['id']} needs a top hit or an empty result")


def assert_autocomplete_token_isolated(
    loaded: dict[str, list[dict[str, Any]]],
) -> None:
    """The prefix token stays off every document except its own dataset."""
    for path, proposals in loaded.items():
        for proposal in proposals:
            if proposal.get("entityUrn") == AUTOCOMPLETE_DATASET:
                continue
            payload = proposal.get("aspect", {}).get("json")
            for text in iter_searchable_text(payload):
                if AUTOCOMPLETE_NAME.casefold() not in text.casefold():
                    continue
                raise AssertionError(
                    f"{AUTOCOMPLETE_NAME} appears in {path} "
                    f"{proposal.get('aspectName')} on {proposal.get('entityUrn')}"
                )


def assert_field_probe_tokens_absent(
    loaded: dict[str, list[dict[str, Any]]],
) -> None:
    """The token stays off the dataset name and off every other shard."""
    for path, proposals in loaded.items():
        for proposal in proposals:
            urn = proposal.get("entityUrn") or ""
            aspect = proposal.get("aspectName")
            if (
                path == "05-catalog-probes.json"
                and "fieldprobe_" in urn
                and aspect
                in {"schemaMetadata", "globalTags", "glossaryTerms", "container"}
            ):
                continue
            payload = proposal.get("aspect", {}).get("json")
            for text in iter_searchable_text(payload):
                folded = text.casefold()
                for token in FIELD_PROBE_TOKENS:
                    if token not in folded:
                        continue
                    raise AssertionError(f"{token} appears in {path} {aspect} on {urn}")


def validate_pack(directory: Path) -> None:
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        _validate_pack(directory)
    finally:
        if was_enabled:
            gc.enable()


def _validate_pack(directory: Path) -> None:
    loaded = load_mcps(directory)
    seen: set[str] = set()
    for path, proposals in loaded.items():
        if not isinstance(proposals, list) or not proposals:
            raise AssertionError(f"{path} must be a non-empty MCP array")
        for proposal in proposals:
            if "systemMetadata" in proposal:
                raise AssertionError(f"{path} must not set systemMetadata")
            urn = proposal["entityUrn"]
            seen.add(urn)
            if proposal["aspectName"].endswith("Key"):
                raise AssertionError(
                    "Key aspects are derived from the URN at index time"
                )
            payload = proposal.get("aspect", {}).get("json")
            if not isinstance(payload, dict) or not payload:
                raise AssertionError(
                    f"{path} {proposal.get('aspectName')} on {urn} is empty. "
                    "The file source only accepts an aspect object with fields."
                )
    for name in LONG_TAIL_SHARDS:
        if name not in loaded:
            raise AssertionError(f"{name} is missing from the datapack")
    judgments = json.loads((directory / "judgments.json").read_text())
    validate_judgments(judgments, seen)
    cranfield_urns = {
        proposal["entityUrn"] for proposal in loaded["02-cranfield-datasets.json"]
    }
    if len(cranfield_urns) != 1400:
        raise AssertionError(
            f"Expected 1400 Cranfield datasets, found {len(cranfield_urns)}"
        )
    benchmark = [
        item for item in judgments["judgments"] if item["group"] == "benchmark"
    ]
    if len(benchmark) != 225:
        raise AssertionError(f"Expected 225 benchmark queries, found {len(benchmark)}")
    field_probes = [
        item for item in judgments["judgments"] if item["group"] == "field-probe"
    ]
    if len(field_probes) != 6:
        raise AssertionError(f"Expected 6 field probes, found {len(field_probes)}")
    autocomplete = [
        item for item in judgments["judgments"] if item["group"] == "autocomplete"
    ]
    if len(autocomplete) != 4:
        raise AssertionError(
            f"Expected 4 autocomplete probes, found {len(autocomplete)}"
        )
    assert_fulltext_probe_tokens_absent(loaded)
    assert_field_probe_tokens_absent(loaded)
    assert_autocomplete_token_isolated(loaded)
    assert_imported_catalog(loaded)
    assert_entity_boost_isolated(loaded)
    validate_business_name_oriented_tiers_profile(directory)
    counts = Counter(item["group"] for item in judgments["judgments"])
    if counts["entity-boost"] != 3 or counts["entity-search"] != 2:
        raise AssertionError(
            "Expected 3 entity-boost probes and 2 entity-search probes, "
            f"found {counts['entity-boost']} and {counts['entity-search']}"
        )


def is_imported_catalog_urn(urn: str) -> bool:
    return (
        SHOWCASE_PREFIX in urn
        or urn.startswith("urn:li:document:ecomm-")
        or urn.startswith("urn:li:structuredProperty:showcase.")
        or urn in IMPORTED_CONTAINER_URNS
    )


def imported_proposals(proposals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        proposal
        for proposal in proposals
        if is_imported_catalog_urn(proposal["entityUrn"])
    ]


def assert_imported_catalog(loaded: dict[str, list[dict[str, Any]]]) -> None:
    """The ecommerce section stays in the committed catalog.

    Every property definition is in the first shard, which waits for completion
    before the business shard assigns those properties.
    """
    business = loaded[BUSINESS_SHARD]
    imported = imported_proposals(business)
    if len(imported) != IMPORTED_PROPOSAL_COUNT:
        raise AssertionError(
            f"Expected {IMPORTED_PROPOSAL_COUNT} imported catalog proposals, "
            f"found {len(imported)}"
        )
    stray = [
        (path, proposal["entityUrn"])
        for path, proposals in loaded.items()
        if path != "01-definitions.json"
        for proposal in proposals
        if proposal["aspectName"] == "propertyDefinition"
    ]
    if stray:
        raise AssertionError(
            f"Property definitions belong in 01-definitions.json, found {stray[:8]}"
        )
    leading = [
        proposal["entityUrn"]
        for proposal in loaded["01-definitions.json"]
        if proposal["aspectName"] == "propertyDefinition"
        and proposal["entityUrn"].startswith("urn:li:structuredProperty:showcase.")
    ]
    if leading != list(IMPORTED_PROPERTY_URNS):
        raise AssertionError(
            "Imported property definitions must be in 01-definitions.json, "
            f"found {leading}"
        )


def assert_entity_boost_isolated(loaded: dict[str, list[dict[str, Any]]]) -> None:
    for path, proposals in loaded.items():
        for proposal in proposals:
            if "entityboost" in proposal["entityUrn"]:
                continue
            payload = proposal.get("aspect", {}).get("json")
            for text in iter_searchable_text(payload):
                if "entityboost" in text.casefold():
                    raise AssertionError(
                        f"entityboost appears in {path} {proposal.get('aspectName')} "
                        f"on {proposal.get('entityUrn')}"
                    )


def unique_display(
    proposals: list[dict[str, Any]], entity_type: str, aspect: str, field: str
) -> tuple[str, str]:
    names: dict[str, set[str]] = {}
    for proposal in proposals:
        if proposal["entityType"] != entity_type or proposal["aspectName"] != aspect:
            continue
        name = proposal["aspect"]["json"].get(field)
        if isinstance(name, str) and name.strip():
            names.setdefault(name, set()).add(proposal["entityUrn"])
    for name, urns in names.items():
        if len(urns) == 1:
            return name, next(iter(urns))
    raise AssertionError(f"No unique {entity_type} {field}")


def entity_weight_probes(
    ecommerce: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    assets = [
        proposal["entityUrn"]
        for proposal in ecommerce
        if proposal["entityType"] == "dataset"
        and proposal["aspectName"] == "datasetProperties"
    ]
    if not assets:
        raise AssertionError("Imported catalog has no dataset to place in the product")
    mcps = [
        mcp(
            ENTITY_BOOST_NODE,
            "glossaryNodeInfo",
            {"name": ENTITY_BOOST_NAME, "definition": ENTITY_BOOST_NAME},
        ),
        mcp(
            ENTITY_BOOST_TERM,
            "glossaryTermInfo",
            {
                "name": ENTITY_BOOST_NAME,
                "definition": ENTITY_BOOST_NAME,
                "termSource": "INTERNAL",
                "parentNode": ENTITY_BOOST_NODE,
            },
        ),
        mcp(
            ENTITY_BOOST_DOMAIN,
            "domainProperties",
            {"name": ENTITY_BOOST_NAME, "description": ENTITY_BOOST_NAME},
        ),
        mcp(
            ENTITY_BOOST_PRODUCT,
            "dataProductProperties",
            {
                "name": ENTITY_BOOST_NAME,
                "description": ENTITY_BOOST_NAME,
                "assets": [{"destinationUrn": assets[0], "outputPort": False}],
            },
        ),
        mcp(ENTITY_BOOST_PRODUCT, "domains", {"domains": [ENTITY_BOOST_DOMAIN]}),
        mcp(
            ENTITY_BOOST_DATASET,
            "datasetProperties",
            {"name": ENTITY_BOOST_NAME, "description": ENTITY_BOOST_NAME},
        ),
    ]
    judgments: list[dict[str, Any]] = [
        {
            "id": "entity-boost-glossary-term",
            "group": "entity-boost",
            "query": ENTITY_BOOST_NAME,
            "entityTypes": ["glossaryTerm", "dataProduct", "dataset"],
            "surfaces": ["keyword"],
            # Glossary term and data product share the name, and their scores are close
            # enough that either can lead. Both stay in the top three with the dataset.
            "containsInTop": {
                "n": 3,
                "values": [
                    "glossaryTerm:entityboost",
                    "dataProduct:entityboost",
                    "catalogprobe,entityboost",
                ],
            },
            "grades": [
                {"urn": ENTITY_BOOST_TERM, "relevance": 1},
                {"urn": ENTITY_BOOST_PRODUCT, "relevance": 2},
                {"urn": ENTITY_BOOST_DATASET, "relevance": 1},
            ],
        },
        {
            "id": "entity-boost-glossary-node",
            "group": "entity-boost",
            "query": ENTITY_BOOST_NAME,
            "entityTypes": ["glossaryNode", "dataProduct"],
            "surfaces": ["keyword"],
            "orderedContains": [
                "dataProduct:entityboost",
                "glossaryNode:entityboost",
            ],
            # The data product weight is above the glossary node, so an equal name
            # ranks the data product first.
            "grades": [
                {"urn": ENTITY_BOOST_NODE, "relevance": 1},
                {"urn": ENTITY_BOOST_PRODUCT, "relevance": 2},
            ],
        },
        {
            "id": "entity-boost-domain",
            "group": "entity-boost",
            "query": ENTITY_BOOST_NAME,
            "entityTypes": ["domain", "dataProduct"],
            "surfaces": ["keyword"],
            "present": ["domain:entityboost", "dataProduct:entityboost"],
            "grades": [
                {"urn": ENTITY_BOOST_DOMAIN, "relevance": 1},
                {"urn": ENTITY_BOOST_PRODUCT, "relevance": 1},
            ],
        },
    ]
    user_name, user_urn = unique_display(
        ecommerce, "corpuser", "corpUserInfo", "displayName"
    )
    group_name, group_urn = unique_display(
        ecommerce, "corpGroup", "corpGroupInfo", "displayName"
    )
    judgments.extend(
        [
            {
                "id": "entity-search-user",
                "group": "entity-search",
                "query": user_name,
                "entityTypes": ["corpuser"],
                "surfaces": ["keyword"],
                "exactTopHit": user_urn,
                "grades": [{"urn": user_urn, "relevance": 2}],
            },
            {
                "id": "entity-search-group",
                "group": "entity-search",
                "query": group_name,
                "entityTypes": ["corpGroup"],
                "surfaces": ["keyword"],
                "exactTopHit": group_urn,
                "grades": [{"urn": group_urn, "relevance": 2}],
            },
        ]
    )
    return mcps, judgments


def shared_label_judgments() -> list[dict[str, Any]]:
    """Probes for shared labels whose entities live in the ecommerce shard."""
    return [
        {
            "id": "label-tool",
            "group": "keyword-probe",
            "query": "sigma",
            "surfaces": ["keyword"],
            "entityTypes": ["chart"],
            "grades": [],
            "expectNoHits": True,
        },
        {
            "id": "label-id",
            "group": "keyword-probe",
            "query": "zqcollarflowid",
            "surfaces": ["keyword"],
            "entityTypes": ["dataFlow"],
            "grades": [
                {
                    "urn": "urn:li:dataFlow:(prefect,zqcollarflowid,zqcollarcluster)",
                    "relevance": 4,
                }
            ],
            "containsInTop": {"n": 5, "values": ["zqcollarflowid"]},
        },
        {
            "id": "label-text",
            "group": "keyword-probe",
            "query": "zqdocbodypolicy",
            "surfaces": ["keyword"],
            "entityTypes": ["document"],
            "grades": [
                {"urn": "urn:li:document:collar-returns-policy", "relevance": 4}
            ],
            "containsInTop": {"n": 5, "values": ["collar-returns-policy"]},
        },
        {
            "id": "label-description",
            "group": "keyword-probe",
            "query": "zqdeprecatednote",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [
                {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:bigquery,jaffle_shop.collar_returns,PROD)",
                    "relevance": 4,
                }
            ],
            "containsInTop": {"n": 5, "values": ["collar_returns"]},
        },
        {
            "id": "label-name",
            "group": "keyword-probe",
            "query": "zqoriginalfilename",
            "surfaces": ["keyword"],
            "entityTypes": ["dataHubFile"],
            "grades": [{"urn": "urn:li:dataHubFile:collar-photo", "relevance": 4}],
            "containsInTop": {"n": 5, "values": ["collar-photo"]},
        },
        {
            "id": "label-custom-properties",
            "group": "keyword-probe",
            "query": "zqcustompropvalue",
            "surfaces": ["keyword"],
            "entityTypes": ["dataFlow"],
            "grades": [
                {
                    "urn": "urn:li:dataFlow:(prefect,zqcollarflowid,zqcollarcluster)",
                    "relevance": 4,
                }
            ],
            "containsInTop": {"n": 5, "values": ["zqcollarflowid"]},
        },
    ]


def quickstart_search_mcps() -> list[dict[str, Any]]:
    mcps: list[dict[str, Any]] = []
    for platform, name in QUICKSTART_SEARCH_DATASETS:
        urn = dataset_urn(platform, name)
        mcps.append(
            mcp(
                urn,
                "datasetProperties",
                {
                    "name": name,
                    "description": f"{platform} dataset from the quickstart catalog.",
                },
            )
        )
        mcps.append(mcp(urn, "status", {"removed": False}))
    return mcps


def quickstart_search_judgments() -> list[dict[str, Any]]:
    """Quickstart "sample" recall. Recorded, not gated: the light rung stops on camelCase names."""
    urns = [
        dataset_urn(platform, name) for platform, name in QUICKSTART_SEARCH_DATASETS
    ]
    return [
        {
            "id": "quickstart-sample-datasets",
            "group": "quickstart-search",
            "query": "sample",
            "surfaces": ["keyword"],
            "entityTypes": ["dataset"],
            "grades": [],
            "containsInTop": {"n": 10, "values": urns},
        },
        {
            "id": "quickstart-sample-across-entities",
            "group": "quickstart-search",
            "query": "sample",
            "surfaces": ["keyword"],
            "entityTypes": [],
            "grades": [],
            "containsInTop": {"n": 10, "values": urns},
        },
    ]


TIER_PROFILE = "business-name-oriented-tiers"
TIER_DEFINITIONS_SHARD = "12-business-name-oriented-tiers-definitions.json"
TIER_SHARD = "13-business-name-oriented-tiers.json"
TIER_TEMPLATE = "urn:li:searchTemplate:businessNameOrientedTiers"
TIER_PLATFORM = "urn:li:dataPlatform:petshop"
BUSINESS_NAME_PROPERTY = "urn:li:structuredProperty:petshop.businessName"
SKU_PROPERTY = "urn:li:structuredProperty:petshop.sku"
ALIAS_PROPERTY = "urn:li:structuredProperty:petshop.alias"
# A deployment can mark many properties as alternative names. The first three are the ones
# the probes name. The rest stand for the others: each is copied into user_defined_1 like
# the first three, and a handful of assets carry a value.
ALTERNATIVE_NAME_PROPERTY_COUNT = 100


def label_property(number: int) -> str:
    return f"urn:li:structuredProperty:petshop.label_{number:03}"


ALTERNATIVE_NAME_PROPERTIES = (
    BUSINESS_NAME_PROPERTY,
    SKU_PROPERTY,
    ALIAS_PROPERTY,
    *(label_property(n) for n in range(4, ALTERNATIVE_NAME_PROPERTY_COUNT + 1)),
)
# How many alternative-name properties, in listed order, the template reads on their own
# fields. Each has an exact, a prefix and an all-words tier of its own, so these keep their
# order among themselves and a match never joins words of two values. Every further
# property shares one tier of each kind, read from user_defined_1, below these, and has
# no order among the shared ones. Each own tier is 100 below the one before, so the
# limit is 5.
OWN_TIER_LIMIT = 5
# The deepest dataset key, in segments, whose last segment the template reads as the name
# of a dataset with no name aspect. Each depth is one tier.
KEY_DEPTH_LIMIT = 8
TIER_GROUPS = (
    "exact-as-typed",
    "business-name-oriented-tiers",
    "flood",
    "tier-paging",
    "name-order",
)
# The entity types the long-tail name-order queries search, as their source suite did.
NAME_ORDER_TYPES = ["chart", "container", "dashboard", "dataset", "domain", "tag"]
# Queries over the core pack's long-tail catalog: names, several words, case variants,
# dotted paths and column names.
NAME_ORDER_QUERIES = (
    "customers",
    "customer",
    "orders",
    "customer orders",
    "account",
    "ACCOUNT",
    "account balance",
    "collaborative actionitems",
    "dog breeds",
    "pet profiles",
    "pet profile",
    "daily",
    "crossplatform users",
    "b2c portals",
    "dataset tags",
    "dim listings",
    "customer lifetime value",
    "customer_id",
    "first_name",
    "number_of_orders",
    "most_recent_order",
    "calm-pagoda-323403.jaffle_shop.customers",
    "jaffle_shop.customers",
    "analytics.pet_details",
    "ReturnRate",
    "dogs in movies",
    "Business Pulse",
    "Sessions Today",
)


def business_name_oriented_tiers_template() -> dict[str, Any]:
    """The stored template the business-name-oriented-tiers probes name.

    One constant score per tier inside a dis_max, so an asset scores as its best
    tier and a flood of weaker matches cannot add up past a stronger one. It matches
    the query as typed, whatever its case, and it also matches by words, through
    separatedWords and separatedPattern, so a name is found however its words are
    joined. Every pattern begins with the first word typed, so none reads every name
    in the index, and no clause is a regexp. It reads display_name, which holds an
    asset's names without its key; path_segments, which holds a dataset key as its whole
    segments, for the path and for an asset with no name aspect; a column's
    id label; the own field of each of the first few alternative-name properties, so
    they keep their order; and user_defined_1, which the other properties are copied
    into.
    """
    query = "{{unquoted}}"
    folded = "{{normalizedKeyword}}"
    name = "display_name"
    shared = "user_defined_1"
    own = ALTERNATIVE_NAME_PROPERTIES[:OWN_TIER_LIMIT]
    if not 0 <= OWN_TIER_LIMIT <= 5:
        raise AssertionError("A sixth own tier would rank below the shared tier")
    column = {"term": {"_entityType": "schemaField"}}
    # A query of several words typed with spaces, and a query typed as one identifier.
    spaced_words = ("#multiWord", "^wholeIdentifier")
    # The query's words one space apart, and the same words as a keyword wildcard that
    # takes any one character between two of them, so adopted pet, adopted_pet and
    # adopted-pet are one query against one name.
    spaced = "{{separatedWords}}"
    pattern = "{{separatedPattern}}"
    has_words = ("#separatedPattern",)
    # A tier that only orders names inside an all-words tier is kept to a query of two
    # words or more.
    several_words = ("#separatedPattern", "#multiWord")
    # (Mustache sections, tier). The sections keep a tier only for queries of that shape.
    tiers: list[tuple[tuple[str, ...], dict[str, Any]]] = []

    def tier(
        boost: int,
        label: str,
        clause: dict[str, Any],
        columns: bool = False,
        sections: tuple[str, ...] = (),
    ) -> None:
        filters = [clause, column] if columns else [clause]
        tiers.append(
            (
                sections,
                {
                    "constant_score": {
                        "boost": boost,
                        "_name": f"tier:{label}",
                        "filter": {"bool": {"filter": filters}},
                    }
                },
            )
        )

    def field(property_urn: str) -> str:
        return "{{" + property_urn + "}}"

    def words(target: str, analyzer: str | None = None) -> dict[str, Any]:
        match: dict[str, Any] = {"query": query, "operator": "and"}
        if analyzer:
            match["analyzer"] = analyzer
        return {"match": {target: match}}

    def words_of_one_value(target: str, analyzer: str | None = None) -> dict[str, Any]:
        # user_defined_1 holds the values of many properties. Two values of one asset
        # are 100 positions apart, so a phrase with less slack than that finds the
        # query's words inside one value, in any order, and never across two.
        phrase: dict[str, Any] = {"query": query, "slop": 90}
        if analyzer:
            phrase["analyzer"] = analyzer
        return {"match_phrase": {target: phrase}}

    def joined(target: str, value: str) -> dict[str, Any]:
        # The pattern is the query's words with ? between them, so it begins with the
        # first word and the engine reads only the names that begin with it.
        return {"wildcard": {target: {"value": value}}}

    def segment() -> dict[str, Any]:
        # One whole segment of a key that is the query's words, however they are joined.
        # path_segments holds each segment as one word, so the pattern is matched against
        # a segment from its first character.
        return {"span_multi": {"match": joined("path_segments", pattern)}}

    def spaced_words_in(target: str) -> dict[str, Any]:
        return {"match": {target: {"query": spaced, "operator": "and"}}}

    def all_words(
        boost: int,
        label: str,
        target: str,
        columns: bool = False,
        clause: Any = words,
    ) -> None:
        # The text search analyzer keeps an identifier such as adopted_pet and its parts
        # at one position, so every word is required only when the query has no
        # separator of its own. A query typed as one identifier is split by the engine's
        # simple analyzer instead, which the index parts also match.
        tier(boost, label, clause(target), columns, sections=("^wholeIdentifier",))
        tier(
            boost,
            f"{label}-identifier",
            clause(target, "simple"),
            columns,
            sections=("#wholeIdentifier",),
        )

    tier(9000, "name-exact-same-case", {"term": {name: {"value": query}}})
    tier(
        8950,
        "glossary-term-exact",
        {
            "bool": {
                "filter": [
                    {"term": {f"{name}.lowercase": {"value": folded}}},
                    {"term": {"_entityType": "glossaryTerm"}},
                ]
            }
        },
    )
    tier(8900, "name-exact", {"term": {f"{name}.lowercase": {"value": folded}}})
    tier(
        8950,
        "glossary-term-exact-any-separator",
        {
            "bool": {
                "filter": [
                    joined(f"{name}.lowercase", pattern),
                    {"term": {"_entityType": "glossaryTerm"}},
                ]
            }
        },
        sections=has_words,
    )
    tier(
        8900,
        "name-exact-any-separator",
        joined(f"{name}.lowercase", pattern),
        sections=has_words,
    )
    # A dataset with no name aspect has no display_name. Its name is the last segment of
    # its key. path_segments.length is the number of segments, so for each depth the tier
    # takes a key of that many segments whose matching segment is not among the ones
    # before the last. A schema or a database named like the query is then not an exact
    # match, and no pattern begins with a wildcard. The tier is a step below the exact
    # tier of a name aspect, so a dataset that has the name comes first.
    for depth in range(1, KEY_DEPTH_LIMIT + 1):
        last = (
            segment()
            if depth == 1
            else {
                "span_not": {
                    "include": segment(),
                    "exclude": {"span_first": {"match": segment(), "end": depth - 1}},
                }
            }
        )
        tier(
            8850,
            f"name-from-key-exact-depth-{depth}",
            {
                "bool": {
                    "filter": [{"term": {"path_segments.length": depth}}, last],
                    "must_not": [{"exists": {"field": name}}],
                }
            },
            sections=has_words,
        )
    tier(8700, "column-exact", {"term": {"id.lowercase": {"value": folded}}}, True)
    tier(
        8700,
        "column-exact-any-separator",
        joined("id.lowercase", pattern),
        True,
        sections=has_words,
    )
    for position, property_urn in enumerate(own):
        tier(
            8000 - 100 * position,
            f"alternative-name-exact-{position}",
            {"term": {field(property_urn): {"value": query, "case_insensitive": True}}},
        )
    # The one exact tier of every property past the own-tier limit. It has no order
    # between those properties, and it stays above a name that only starts with the query.
    tier(
        7050,
        "alternative-name-exact-shared",
        {"term": {f"{shared}.lowercase": {"value": folded}}},
    )
    # An alternative name equal to the query however its words are joined. A property
    # inside the own-tier limit is in user_defined_1 too, so across separators it ranks
    # here, with no order between properties.
    tier(
        7050,
        "alternative-name-exact-any-separator",
        joined(f"{shared}.lowercase", pattern),
        sections=has_words,
    )
    # A name starts with the query when its keyword does and its words include the query
    # words, so kibblex does not start with kibble.
    tier(
        7000,
        "name-prefix-any-separator",
        {
            "bool": {
                "filter": [
                    joined(f"{name}.lowercase", pattern + "*"),
                    spaced_words_in(f"{name}.text"),
                ]
            }
        },
        sections=has_words,
    )
    tier(
        6900,
        "column-prefix-any-separator",
        {
            "bool": {
                "filter": [
                    joined("id.lowercase", pattern + "*"),
                    spaced_words_in("id.text"),
                ]
            }
        },
        True,
        sections=has_words,
    )
    tier(
        5450,
        "alternative-name-prefix-any-separator",
        {
            "bool": {
                "filter": [
                    joined(f"{shared}.lowercase", pattern + "*"),
                    {"match_phrase": {f"{shared}.text": {"query": spaced, "slop": 90}}},
                ]
            }
        },
        sections=has_words,
    )
    tier(
        7000,
        "name-prefix",
        {
            "bool": {
                "filter": [
                    {"prefix": {f"{name}.lowercase": {"value": folded}}},
                    words(f"{name}.text"),
                ]
            }
        },
    )
    tier(
        6900,
        "column-prefix",
        {
            "bool": {
                "filter": [
                    {"prefix": {"id.lowercase": {"value": folded}}},
                    words("id.text"),
                ]
            }
        },
        True,
    )
    for position, property_urn in enumerate(own):
        tier(
            6000 - 100 * position,
            f"alternative-name-prefix-{position}",
            {
                "bool": {
                    "filter": [
                        {
                            "prefix": {
                                field(property_urn): {
                                    "value": query,
                                    "case_insensitive": True,
                                }
                            }
                        },
                        words(field(property_urn) + ".text"),
                    ]
                }
            },
        )
    tier(
        5450,
        "alternative-name-prefix-shared",
        {
            "bool": {
                "filter": [
                    {"prefix": {f"{shared}.lowercase": {"value": folded}}},
                    words_of_one_value(f"{shared}.text"),
                ]
            }
        },
    )
    # Inside the names that hold every word, one that holds them next to each other, in
    # the order typed, comes before one that only holds them somewhere. A name joined by
    # underscores holds its words at one position, so this orders names written with
    # spaces.
    tier(
        5200,
        "name-adjacent-words",
        {"match_phrase": {f"{name}.text": {"query": query}}},
        sections=spaced_words,
    )
    all_words(5000, "name-all-words", f"{name}.text")
    # The same on the stemmed subfield, so a name that differs from the query only by a
    # plural ending still ranks above the names that match one word.
    tier(
        4950,
        "name-all-words-stemmed",
        {"match": {f"{name}.stemmed": {"query": spaced, "operator": "and"}}},
        sections=has_words,
    )
    all_words(4900, "column-all-words", "id.text", columns=True)
    for position, property_urn in enumerate(own):
        all_words(
            4000 - 100 * position,
            f"alternative-name-all-words-{position}",
            field(property_urn) + ".text",
        )
    all_words(
        3450,
        "alternative-name-all-words-shared",
        f"{shared}.text",
        clause=words_of_one_value,
    )
    # The same step inside the alternative names, as a phrase on a value's words.
    tier(
        4050,
        "alternative-name-adjacent-words",
        {"match_phrase": {f"{shared}.text": {"query": spaced}}},
        sections=several_words,
    )
    # The query is a path match when it is a whole segment of the key: a table under a
    # schema called kibble, and not one under kibble_db. The query is read as typed, so a
    # dotted query matches segments next to each other.
    tier(3000, "path-match", {"match_phrase": {"path_segments": {"query": query}}})
    # A query that stops inside a word still reaches the names that start with it.
    tier(
        2000,
        "name-starts-inside-word",
        {"prefix": {f"{name}.lowercase": {"value": folded}}},
    )
    tier(
        1000,
        "any-word",
        {
            "multi_match": {
                "query": query,
                "fields": [
                    "name.text",
                    "name.stemmed",
                    "id.text",
                    "name_1.text",
                    "qualifiedName.text",
                    "description.text",
                    "other.text",
                    f"{shared}.text",
                ]
                + [field(urn) + ".text" for urn in own],
            }
        },
    )
    rendered = ""
    for sections, clause in tiers:
        text = ("," if rendered else "") + json.dumps(clause, sort_keys=True)
        for section in reversed(sections):
            text = "{{" + section + "}}" + text + "{{/" + section[1:] + "}}"
        rendered += text
    body = {
        "bool": {
            "minimum_should_match": 1,
            "should": [
                {"dis_max": {"tie_breaker": 0.0, "queries": ["TIERS"]}},
                # Orders assets inside one tier. It is too small to cross tiers.
                {"match": {"name.text": {"query": query, "boost": 0.001}}},
            ],
        }
    }
    return {
        "name": "Petshop tier order",
        "description": "One constant score per match tier. Used by the business-name-oriented-tiers profile.",
        "dialect": "ELASTICSEARCH",
        "apiVersion": 1,
        "editable": True,
        "query": json.dumps(body, sort_keys=True).replace('"TIERS"', rendered),
        "functionScore": json.dumps(
            {
                "functions": [{"weight": 1.0}],
                "score_mode": "multiply",
                "boost_mode": "multiply",
            },
            sort_keys=True,
        ),
        "routes": [],
    }


class _TierCatalog:
    """Collects the assets and judgments of the business-name-oriented-tiers profile."""

    def __init__(self) -> None:
        self.proposals: list[dict[str, Any]] = []
        self.judgments: list[dict[str, Any]] = []

    def table(
        self,
        key: str,
        name: str | None = None,
        *,
        business: str | None = None,
        sku: str | None = None,
        alias: str | None = None,
        description: str | None = None,
        columns: Iterable[str] = (),
        popular: bool = False,
        edited: str | None = None,
        qualified: str | None = None,
        labels: dict[int, str] | None = None,
    ) -> str:
        """One dataset. Its name is the last segment of its key unless given."""
        urn = dataset_urn("petshop", key)
        properties = {"name": name or key.rsplit(".", 1)[-1]}
        if qualified:
            properties["qualifiedName"] = qualified
        if description:
            properties["description"] = description
        aspects: list[tuple[str, dict[str, Any]]] = [("datasetProperties", properties)]
        values = {
            BUSINESS_NAME_PROPERTY: business,
            SKU_PROPERTY: sku,
            ALIAS_PROPERTY: alias,
            **{label_property(n): value for n, value in (labels or {}).items()},
        }
        if any(values.values()):
            aspects.append(("structuredProperties", _assigned(values)))
        fields = [schema_field(path) for path in columns]
        if fields:
            schema = {
                **schema_metadata(fields),
                "schemaName": "petshop",
                "platform": TIER_PLATFORM,
            }
            aspects.append(("schemaMetadata", schema))
        if popular:
            aspects.append(("usageFeatures", {"queryCountPercentileLast30Days": 100}))
        if edited:
            aspects.append(
                ("editableDatasetProperties", {**change_stamps(), "name": edited})
            )
        self.proposals.extend(
            mcp(urn, aspect_name, aspect) for aspect_name, aspect in aspects
        )
        return urn

    def unnamed(self, key: str) -> str:
        """One dataset with no name aspect. The UI shows the last segment of its key."""
        urn = dataset_urn("petshop", key)
        self.proposals.append(mcp(urn, "status", {"removed": False}))
        return urn

    def column(self, parent: str, path: str, business: str | None = None) -> str:
        """One column as its own search result."""
        urn = f"urn:li:schemaField:({parent},{path})"
        self.proposals.append(mcp(urn, "status", {"removed": False}))
        if business:
            assignment = _assigned({BUSINESS_NAME_PROPERTY: business})
            self.proposals.append(mcp(urn, "structuredProperties", assignment))
        return urn

    def check(
        self,
        group: str,
        query_id: str,
        query: str,
        entity_types: list[str] | None = None,
        **conditions: Any,
    ) -> None:
        self.judgments.append(
            {
                "id": f"{group}-{query_id}",
                "group": group,
                "query": query,
                "surfaces": ["keyword"],
                "entityTypes": entity_types or ["dataset"],
                "grades": [],
                "searchTemplate": TIER_TEMPLATE,
                **conditions,
            }
        )

    def walk(
        self,
        query_id: str,
        query: str,
        *,
        page_size: int,
        pages: int,
        tiers: list[tuple[str, list[str]]],
        whole_flood: bool,
        entity_types: list[str] | None = None,
    ) -> None:
        """A page-by-page walk. The tiers are every asset the walk may return, best first."""
        self.judgments.append(
            {
                "id": f"tier-paging-{query_id}",
                "group": "tier-paging",
                "query": query,
                "surfaces": ["keyword"],
                "entityTypes": entity_types or ["dataset"],
                "grades": [],
                "searchTemplate": TIER_TEMPLATE,
                "pageSize": page_size,
                "pages": pages,
                "tiers": [{"name": name, "urns": urns} for name, urns in tiers],
                "wholeFlood": whole_flood,
            }
        )

    def tier(self, query_id: str, query: str, **conditions: Any) -> None:
        self.check("business-name-oriented-tiers", query_id, query, **conditions)

    def flood(self, query_id: str, query: str, **conditions: Any) -> None:
        self.check("flood", query_id, query, **conditions)


def _assigned(values: dict[str, str | None]) -> dict[str, Any]:
    return {
        "properties": [
            {
                "propertyUrn": property_urn,
                "values": [{"string": value}],
                "created": stamp(),
                "lastModified": stamp(),
            }
            for property_urn, value in values.items()
            if value is not None
        ]
    }


def _top(urns: list[str]) -> dict[str, Any]:
    return {"n": len(urns), "values": urns}


def _tier_exact_as_typed(c: _TierCatalog) -> None:
    # The headline case. A name typed exactly as it is stored is an exact match and comes
    # first, whether the name is in a name aspect or only in the key, as an asset known
    # from lineage alone has it. The other tables carry what real tables carry: the
    # query's words in a longer name, in a description, in a column, and usage.
    about = "big_dog feed. Joins big_dog history to the big_dog register."
    named = c.table("shop.den.big_dog")
    key_only = c.unnamed("lineage.raw.big_dog")
    others = [
        c.table("shop.den.big_dog_foo", description=about, popular=True),
        c.table("shop.den.8348342_big_dog", description=about, popular=True),
        c.table("shop.den.big_hairy_dog", description=about, popular=True),
        c.table(
            "shop.den.customer_ledger",
            description=about,
            columns=["id", "big_dog", "big_dog_status", "balance"],
            popular=True,
        ),
    ]
    c.check(
        "exact-as-typed",
        "name-and-key-only",
        "big_dog",
        candidateUrns=[named, key_only, *others],
        orderedContains=[named, key_only],
    )
    c.check("exact-as-typed", "first-of-all-results", "big_dog", exactTopHit=named)
    # A dataset known only by its key is an exact match when the last segment of the key
    # is the query, not when a schema above it is. The dataset under the schema sorts
    # first by URN, so a tie cannot pass the probe.
    last_segment = c.unnamed("lineage.zone.reef_tank")
    starts_with = c.table("shop.den.reef_tank_log")
    under_schema = c.unnamed("lineage.reef_tank.feed")
    chain = [last_segment, starts_with, under_schema]
    c.check(
        "exact-as-typed",
        "key-only-last-segment-not-schema",
        "reef_tank",
        candidateUrns=chain,
        orderedContains=chain,
    )
    # The same for a key whose last segment is one word. The dataset that holds the word
    # inside a longer segment sorts first by URN, so a tie cannot pass the probe.
    one_word = c.unnamed("lineage.zone.gecko")
    starts_with_word = c.table("shop.den.gecko_log")
    word_inside = c.unnamed("lineage.area.night_gecko_feed")
    chain = [one_word, starts_with_word, word_inside]
    c.check(
        "exact-as-typed",
        "key-only-one-word",
        "gecko",
        candidateUrns=chain,
        orderedContains=chain,
    )
    # The same for a warehouse-shaped table: an uppercase name, a dotted key, a qualified
    # name and a wide schema, typed in lowercase. The other table has the name as the
    # start of its own and in nine of its columns.
    wide = c.table(
        "petshop_fin.core.paw_log",
        "PAW_LOG",
        qualified="PETSHOP_FIN.CORE.PAW_LOG",
        columns=["ID", "NAME", "STATUS", *(f"COL_{i:02}" for i in range(1, 31))],
    )
    columns_carry_it = c.table(
        "petshop_fin.core.paw_log_balance_daily",
        "PAW_LOG_BALANCE_DAILY",
        qualified="PETSHOP_FIN.CORE.PAW_LOG_BALANCE_DAILY",
        description="PAW_LOG balances by day. One row for each PAW_LOG.",
        columns=[
            "PAW_LOG",
            *(f"PAW_LOG_{part}" for part in ("ID", "TYPE", "STATUS", "OWNER")),
            *(f"PAW_LOG_{part}" for part in ("OPENED", "CLOSED", "REGION", "TIER")),
            *(f"BAL_{i:02}" for i in range(1, 16)),
        ],
        popular=True,
    )
    c.check(
        "exact-as-typed",
        "uppercase-name-dotted-key",
        "paw_log",
        candidateUrns=[wide, columns_carry_it],
        orderedContains=[wide, columns_carry_it],
    )
    c.check(
        "exact-as-typed",
        "uppercase-name-on-top-of-all-results",
        "paw_log",
        exactTopHit=wide,
    )


def _tier_all_tiers(c: _TierCatalog) -> None:
    # The eight tiers for a two-word query, among 400 tables whose path holds
    # both words in separate segments and 80 tables that hold one word.
    ranked = [
        c.table("shop.core.adopted_pet"),
        c.table("shop.core.intake_registry", business="Adopted Pet"),
        c.table("shop.core.adopted_pet_txn"),
        c.table("shop.core.txn_archive", business="Adopted Pet Transaction"),
        c.table("shop.core.pet_records_adopted"),
        c.table("shop.core.daily_snapshot", business="Pet Records Adopted Daily"),
        c.table("shop.adopted_pet.ledger_seven"),
        c.table("shop.core.ledger_eight", description="One row for each adopted pet."),
    ]
    for i in range(400):
        c.table(f"adopted_db.pet_area.tbl_{i}", popular=i % 4 == 0)
    for i in range(40):
        c.table(f"shop.journal.adopted_journal_{i}")
        c.table(f"shop.policy.pet_policy_{i}")
    c.tier("all-tiers-underscore-query", "adopted_pet", orderedContains=ranked[:7])
    for upper in range(7):
        pair = ranked[upper : upper + 2]
        c.tier(
            f"{upper + 1}-over-{upper + 2}",
            "adopted pet",
            candidateUrns=pair,
            orderedContains=pair,
        )
    c.flood("path-matches", "adopted pet", containsInTop=_top(ranked[:6]))


def _tier_single_word(c: _TierCatalog) -> None:
    # The same tiers for one word, searched across entity types. The floods hold the
    # word in a key segment, a column, a description, or as the start of a longer word.
    kibble = [
        c.table("shop.core.kibble"),
        c.table("shop.core.feed_catalog", business="Kibble"),
        c.table("shop.core.kibble_summary"),
        c.table("shop.core.feed_orders", business="Kibble Purchases"),
        c.table("shop.core.daily_kibble_usage"),
        c.table("shop.core.pantry_levels", business="Weekly Kibble Usage"),
        c.table("shop.kibble.stock_levels"),
    ]
    holder = c.table("shop.core.pet_food_orders", columns=["kibble"], popular=True)
    for i in range(400):
        c.table(f"kibble_db.core.tbl_{i}", popular=i % 4 == 0)
    for i in range(60):
        c.table(
            f"feed.raw.feed_tbl_{i}",
            description=f"Kibble deliveries, batch {i}.",
            columns=["kibble_id", "kibble_qty"],
            popular=True,
        )
    for i in range(40):
        c.table(f"shop.rollups.kibblex_rollup_{i}")
        c.proposals.append(
            mcp(
                f"urn:li:tag:kibblex_{i}",
                "tagProperties",
                {"name": f"kibblex_{i}", "description": "Kibblex tag."},
            )
        )
        c.proposals.append(
            mcp(
                f"urn:li:chart:(petshop,kibblex_trend_{i})",
                "chartInfo",
                {
                    "title": f"Kibblex trend {i}",
                    "description": "Kibblex trend.",
                    "lastModified": change_stamps(),
                },
            )
        )
    c.tier(
        "single-word-all-tiers",
        "kibble",
        entity_types=KEYWORD_ENTITY_TYPES,
        orderedContains=kibble[:6],
    )
    c.tier(
        "single-word-path-match-over-any-word",
        "kibble",
        entity_types=KEYWORD_ENTITY_TYPES,
        orderedContains=kibble,
    )
    for upper in (2, 4, 6):
        pair = kibble[upper - 1 : upper + 1]
        c.tier(
            f"single-word-{upper}-over-{upper + 1}",
            "kibble",
            candidateUrns=pair,
            orderedContains=pair,
        )
    c.flood(
        "weak-matches",
        "kibble",
        entity_types=KEYWORD_ENTITY_TYPES,
        containsInTop=_top(kibble[:6]),
    )
    c.flood(
        "exact-name-on-top",
        "kibble",
        entity_types=KEYWORD_ENTITY_TYPES,
        exactTopHit=kibble[0],
    )
    c.flood(
        "name-over-popular-column-holder",
        "kibble",
        candidateUrns=[kibble[0], holder],
        orderedContains=[kibble[0], holder],
    )


def _tier_overflow(c: _TierCatalog) -> None:
    # More strong matches than weak ones can hide: three exact names, five names that
    # start with the word, and 300 business names that hold it.
    groomed = [c.table(f"salon_{i}.grooming") for i in range(3)]
    appointments = [c.table(f"shop.core.grooming_appointments_{i}") for i in range(5)]
    logs = [
        c.table(f"shop.logs.log_{i:03}", business=f"Daily Grooming Log {i}")
        for i in range(300)
    ]
    c.flood("overflow-exact-names", "grooming", containsInTop=_top(groomed))
    c.flood(
        "overflow-name-prefixes",
        "grooming",
        containsInTop=_top(groomed + appointments),
    )
    c.walk(
        "flood",
        "grooming",
        page_size=10,
        pages=6,
        tiers=[
            ("exact name", groomed),
            ("name prefix", appointments),
            ("business name holds the word", logs),
        ],
        whole_flood=False,
    )


def _tier_deep_flood(c: _TierCatalog) -> None:
    # A flood deep enough to walk for more than thirty pages. Every asset that holds a
    # word of the query is in one of the tiers, and the sizes are uneven so some tier
    # boundaries fall inside a page and some on a page edge: after 7, 20, 26, 30, 64,
    # 110, 171 and 220 results, with 333 in all. A key holds neither word, so a
    # dataset is in a tier only by its name, an alternative name or its description.
    count = 0

    def tables(
        size: int,
        *,
        name: str | None = None,
        business: str | None = None,
        sku: str | None = None,
        alias: str | None = None,
        description: str | None = None,
    ) -> list[str]:
        nonlocal count
        urns = []
        for i in range(size):
            count += 1
            urns.append(
                c.table(
                    f"deep.pool.r_{count:03}",
                    name.format(i=i) if name else f"pool record {count:03}",
                    business=business.format(i=i) if business else None,
                    sku=sku,
                    alias=alias,
                    description=description.format(i=i) if description else None,
                )
            )
        return urns

    tiers = [
        ("exact name", tables(7, name="axolotl lagoon")),
        ("exact business name", tables(13, business="Axolotl Lagoon")),
        ("exact SKU", tables(6, sku="Axolotl Lagoon")),
        ("exact alias", tables(4, alias="Axolotl Lagoon")),
        ("name prefix", tables(34, name="axolotl lagoon census {i}")),
        ("business name prefix", tables(46, business="Axolotl Lagoon Survey {i}")),
        ("every word in the name", tables(61, name="daily lagoon axolotl count {i}")),
        (
            "every word in the business name",
            tables(49, business="Weekly Lagoon Axolotl Sheet {i}"),
        ),
        (
            "one word",
            tables(40, name="axolotl feeding {i}")
            + tables(40, name="lagoon cleaning {i}")
            + tables(33, description="Notes on the axolotl tank, sheet {i}."),
        ),
    ]
    for page_size, pages in ((10, 33), (20, 16)):
        c.walk(
            f"deep-flood-pages-of-{page_size}",
            "axolotl lagoon",
            page_size=page_size,
            pages=pages,
            tiers=tiers,
            whole_flood=True,
        )


def _tier_deep_flood_across_separators(c: _TierCatalog) -> None:
    # A second deep flood, for the tiers that match by words. The query is typed with a
    # space, and the names and alternative names that are an exact or a prefix match
    # are joined by an underscore or a hyphen. Alternative names are in lowercase,
    # since a property's own field keeps the written case. The tiers end after 4, 12,
    # 20, 25, 62, 100, 126, 180, 203 and 234 results, with 335 in all.
    count = 0

    def tables(
        size: int,
        *,
        names: tuple[str, ...] = (),
        business: str | None = None,
        sku: str | None = None,
    ) -> list[str]:
        nonlocal count
        urns = []
        for i in range(size):
            count += 1
            name = names[i % len(names)] if names else "glade record {n:03}"
            urns.append(
                c.table(
                    f"deep.glade.g_{count:03}",
                    name.format(i=i, n=count),
                    business=business.format(i=i) if business else None,
                    sku=sku,
                )
            )
        return urns

    tiers = [
        ("exact name as typed", tables(4, names=("tapir meadow",))),
        (
            "exact name with other separators",
            tables(8, names=("tapir_meadow", "tapir-meadow")),
        ),
        ("exact business name", tables(8, business="tapir_meadow")),
        ("exact SKU", tables(5, sku="tapir-meadow")),
        (
            "name prefix",
            tables(37, names=("tapir_meadow_census_{i}", "tapir-meadow-census-{i}")),
        ),
        ("business name prefix", tables(38, business="tapir_meadow_survey_{i}")),
        (
            "words next to each other in the name",
            tables(26, names=("daily tapir meadow count {i}",)),
        ),
        (
            "every word in the name",
            tables(54, names=("weekly meadow tapir tally {i}",)),
        ),
        (
            "words next to each other in the business name",
            tables(23, business="Seasonal Tapir Meadow Report {i}"),
        ),
        (
            "every word in the business name",
            tables(31, business="Meadow Region Tapir Sheet {i}"),
        ),
        (
            "one word",
            tables(50, names=("tapir feeding {i}",))
            + tables(51, names=("meadow mowing {i}",)),
        ),
    ]
    for page_size, pages in ((10, 33), (20, 16)):
        c.walk(
            f"deep-flood-across-separators-pages-of-{page_size}",
            "tapir meadow",
            page_size=page_size,
            pages=pages,
            tiers=tiers,
            whole_flood=True,
        )


def _tier_deep_flood_every_tier(c: _TierCatalog) -> None:
    # A third deep flood, with every tier of the template in it, for datasets and
    # columns. It adds the tiers that need display_name, path_segments and
    # user_defined_1: a dataset known only by its key, an alternative name in a property
    # past the own-tier limit or typed with other separators, a plural ending, and the
    # path. A key holds neither word of the query except where the tier is about the
    # key. The tiers end after 3, 10, 16, 20, 26, 29, 31, 33, 35, 44, 70, 82, 103, 110,
    # 134, 151, 180, 191, 200, 214, 236, 254, 280 and 286 results, with 336 in all.
    count = 0

    def key() -> str:
        nonlocal count
        count += 1
        return f"deep.gorge.r_{count:03}"

    def named(size: int, *names: str) -> list[str]:
        return [c.table(key(), names[i % len(names)].format(i=i)) for i in range(size)]

    def valued(size: int, field: str, value: str) -> list[str]:
        urns = []
        for i in range(size):
            name = f"gorge record {count + 1:03}"
            text = value.format(i=i)
            if field.isdigit():
                urns.append(c.table(key(), name, labels={int(field): text}))
            elif field == "business":
                urns.append(c.table(key(), name, business=text))
            elif field == "sku":
                urns.append(c.table(key(), name, sku=text))
            else:
                urns.append(c.table(key(), name, alias=text))
        return urns

    def columns(size: int, path: str, one_parent: bool) -> list[str]:
        # A column named like the query needs a parent of its own.
        parent = c.table(key(), f"gorge record {count:03}")
        urns = []
        for i in range(size):
            if not one_parent and i:
                parent = c.table(key(), f"gorge record {count:03}")
            urns.append(c.column(parent, path.format(i=i)))
        return urns

    tiers = [
        ("exact name in the case typed", named(3, "ibex ravine")),
        (
            "exact name",
            named(7, "Ibex Ravine", "ibex_ravine", "IBEX-RAVINE"),
        ),
        (
            "dataset known only by its key",
            [c.unnamed(f"deep.gorge_{i}.ibex_ravine") for i in range(4)]
            + [
                c.unnamed("gorge.ibex_ravine"),
                c.unnamed("deep.gorge.north.ibex_ravine"),
            ],
        ),
        ("exact column", columns(4, "ibex_ravine", one_parent=False)),
        ("exact business name", valued(6, "business", "Ibex Ravine")),
        ("exact SKU", valued(3, "sku", "Ibex Ravine")),
        ("exact alias", valued(2, "alias", "Ibex Ravine")),
        ("exact fourth property", valued(2, "4", "Ibex Ravine")),
        ("exact fifth property", valued(2, "5", "Ibex Ravine")),
        (
            "exact value of a further property, or with other separators",
            valued(3, "57", "Ibex Ravine")
            + valued(2, "100", "Ibex Ravine")
            + valued(4, "business", "IBEX_RAVINE"),
        ),
        (
            "name prefix",
            named(26, "ibex_ravine_census_{i}", "Ibex Ravine Census {i}"),
        ),
        ("column prefix", columns(12, "ibex_ravine_depth_{i}", one_parent=True)),
        ("business name prefix", valued(21, "business", "Ibex Ravine Survey {i}")),
        ("SKU prefix", valued(7, "sku", "Ibex Ravine Stock {i}")),
        (
            "prefix of a further property, or with other separators",
            valued(13, "57", "Ibex Ravine Extract {i}")
            + valued(11, "business", "Ibex_Ravine_Plan_{i}"),
        ),
        (
            "words next to each other in the name",
            named(17, "daily ibex ravine count {i}"),
        ),
        ("every word in the name", named(29, "weekly ravine ibex tally {i}")),
        (
            "every word in the name, one with a plural ending",
            named(11, "weekly ravines ibex notes {i}"),
        ),
        ("every word in a column", columns(9, "ravine_zone_ibex_{i}", one_parent=True)),
        (
            "words next to each other in an alternative name",
            valued(14, "business", "Seasonal Ibex Ravine Report {i}"),
        ),
        (
            "every word in the business name",
            valued(22, "business", "Ravine Region Ibex Sheet {i}"),
        ),
        (
            "every word in a further property",
            valued(18, "57", "Ravine Zone Ibex Card {i}"),
        ),
        (
            "path",
            [
                c.table(f"deep.ibex.ravine.t_{i:02}", f"gorge table {i:02}")
                for i in range(26)
            ],
        ),
        ("name starts inside a word", named(6, "ibex ravinelands {i}")),
        (
            "one word",
            named(25, "ibex feeding {i}") + named(25, "ravine mapping {i}"),
        ),
    ]
    for page_size, pages in ((10, 33), (20, 16)):
        c.walk(
            f"deep-flood-every-tier-pages-of-{page_size}",
            "ibex ravine",
            page_size=page_size,
            pages=pages,
            tiers=tiers,
            whole_flood=True,
            entity_types=["dataset", "schemaField"],
        )


def _tier_exact_value(c: _TierCatalog) -> None:
    # A business name equal to the query above business names that start with it and go on.
    vaccinated = [
        c.table(f"shop.clinic.clinic_roll_{i}", business="Vaccinated Animal")
        for i in range(3)
    ]
    vaccinated_orders = c.table("shop.clinic.vaccinated_animal_orders")
    prefixed = [
        c.table(
            f"shop.clinic.clinic_note_{i}",
            business="Non-Vaccinated Animal",
            popular=True,
        )
        for i in range(20)
    ]
    c.flood(
        "exact-alternative-name-over-prefix",
        "Vaccinated Animal",
        containsInTop=_top(vaccinated),
    )
    chain = [vaccinated[0], vaccinated_orders, prefixed[0]]
    c.tier(
        "exact-alternative-name-over-name-prefix",
        "Vaccinated Animal",
        candidateUrns=chain,
        orderedContains=chain,
    )


def _tier_name_over_property(c: _TierCatalog) -> None:
    # At the same match level the asset's name comes before the business name.
    clip = [
        c.table("shop.parts.harness_clip"),
        c.table("shop.parts.fitting_parts", business="harness_clip"),
        c.table("shop.parts.spare_harness_clip_bin"),
        c.table("shop.parts.fitting_refills", business="refill harness_clip pack"),
    ]
    c.tier("name-over-alternative-name-chain", "harness_clip", orderedContains=clip)
    feeding = c.table("shop.feeding.feeding_log")
    bowl = [
        c.column(feeding, "bowl_fill_ml"),
        c.column(feeding, "qty_a", business="bowl_fill_ml"),
        c.column(feeding, "avg_bowl_fill_ml_7d"),
        c.column(feeding, "qty_b", business="avg bowl_fill_ml reading"),
    ]
    c.tier(
        "column-name-over-alternative-name-chain",
        "bowl_fill_ml",
        entity_types=["schemaField"],
        orderedContains=bowl,
    )


def _tier_columns(c: _TierCatalog) -> None:
    # A dataset before a column of the same exact name, and a column found by its name.
    weight = c.table("shop.core.pet_weight_kg")
    weight_column = c.column(c.table("shop.core.weigh_ins"), "pet_weight_kg")
    c.table("shop.core.pet_weight_kg_history")
    c.table("shop.core.pet_weight_kg_audit")
    c.flood(
        "dataset-before-same-name-column",
        "pet_weight_kg",
        entity_types=["dataset", "schemaField"],
        orderedContains=[weight, weight_column],
    )
    feed_plan = c.table("shop.core.feed_plan", columns=["KENNEL_FEED_DAILY_QTY"])
    feed_column = c.column(feed_plan, "KENNEL_FEED_DAILY_QTY")
    for i in range(20):
        c.table(f"shop.master.kennel_feed_mstr_{i:03}", popular=True)
    c.flood(
        "column-found-by-exact-name",
        "KENNEL_FEED_DAILY_QTY",
        entity_types=["dataset", "schemaField"],
        exactTopHit=feed_column,
    )
    quota = [
        c.table("shop.core.terrarium_quota"),
        c.table("shop.core.terrarium_quota_daily"),
        c.table("shop.core.habitat_report", business="Terrarium Quota Report"),
    ]
    for i in range(60):
        ledger = c.table(
            f"shop.ledgers.ledger_{i}",
            columns=["terrarium_quota", "quota_terrarium_total"],
            popular=True,
        )
        c.column(ledger, "terrarium_quota")
        c.table(f"shop.accounts.account_quota_{i}")
    c.flood(
        "dataset-over-exact-columns",
        "terrarium_quota",
        entity_types=["dataset", "schemaField"],
        exactTopHit=quota[0],
    )
    c.flood("multi-word-over-columns", "terrarium quota", orderedContains=quota)
    # Among columns, a prefix match on the column's name before a flood of columns whose
    # business name is a prefix match.
    sand_depth = c.column(c.table("shop.core.tray_logs"), "litter_tray_sand_depth")
    metrics = c.table("shop.core.cattery_metrics")
    for i in range(60):
        c.column(metrics, f"m{i:03}", business=f"Litter Tray Reading {i}")
    c.flood(
        "column-name-prefix-over-alternative-name-prefix",
        "litter tray",
        entity_types=["schemaField"],
        orderedContains=[sand_depth, "cattery_metrics"],
    )


def _tier_stem_flood(c: _TierCatalog) -> None:
    # An exact name above a flood of names that share its stem.
    whelped = c.table("shop.breeding.whelped")
    for i in range(300):
        c.table(f"shop.breeding.{'whelp' if i % 2 else 'whelps'}_{i:04}")
    c.flood("stem-only-names", "whelped", exactTopHit=whelped)


def _tier_short_parts(c: _TierCatalog) -> None:
    # Names of eight one-letter parts, which the text analyzers drop as too short.
    underscored = c.table("shop.parts.K_E_N_N_E_L_I_D")
    hyphenated = c.table("shop.parts.k-e-n-n-e-l-i-d")
    c.tier("eight-part-underscore-name", "K_E_N_N_E_L_I_D", exactTopHit=underscored)
    c.tier("eight-part-hyphen-name", "k-e-n-n-e-l-i-d", exactTopHit=hyphenated)


def _tier_edited_name(c: _TierCatalog) -> None:
    # A name edited in the product counts as the asset's name.
    renamed = c.table("shop.raw.tbl_raw_0042", edited="Ferret Admissions Register")
    admissions = [
        c.table(f"shop.core.ferret_admissions_{suffix}")
        for suffix in ("2030", "daily", "audit")
    ]
    for i in range(150):
        c.table(f"shop.copies.intake_copy_{i}", business=f"Ferret Admissions Copy {i}")
    c.tier("edited-name-exact", "Ferret Admissions Register", exactTopHit=renamed)
    c.flood(
        "name-prefix-over-alternative-name-prefix",
        "ferret admissions",
        containsInTop=_top(admissions + [renamed]),
    )


def _tier_no_name_aspect(c: _TierCatalog) -> None:
    # A dataset with no name aspect is known by the last segment of its key, and that is
    # the name the UI shows. A query equal to it is an exact match on the name, above a
    # prefix match. The prefix match sorts first by URN, so a tie cannot pass the probe.
    prefix_match = c.table("shop.den.archive_7", "unnamed_otter_log_archive")
    key_only = c.unnamed("shop.den.unnamed_otter_log")
    c.tier(
        "name-from-key-exact",
        "unnamed otter log",
        candidateUrns=[key_only, prefix_match],
        orderedContains=[key_only, prefix_match],
    )
    # The same for the datasets of the exact-as-typed cases, typed as plain words. The
    # dataset with a name aspect comes first, the one known only by its key next, and a
    # dataset under a schema named like the query is not an exact match.
    named = dataset_urn("petshop", "shop.den.big_dog")
    beside = dataset_urn("petshop", "lineage.raw.big_dog")
    starts_with = dataset_urn("petshop", "shop.den.big_dog_foo")
    c.tier(
        "name-from-key-exact-below-a-named-dataset",
        "big dog",
        candidateUrns=[named, beside, starts_with],
        orderedContains=[named, beside, starts_with],
    )
    chain = [
        dataset_urn("petshop", "lineage.zone.reef_tank"),
        dataset_urn("petshop", "shop.den.reef_tank_log"),
        dataset_urn("petshop", "lineage.reef_tank.feed"),
    ]
    c.tier(
        "name-from-key-exact-last-segment-not-schema",
        "reef tank",
        candidateUrns=chain,
        orderedContains=chain,
    )


def _tier_name_tiers(c: _TierCatalog) -> None:
    # Where the words sit in a name: the whole name, its start, its end, its middle,
    # between, then the path, then one word, a misspelling, or the description.
    hutch = [
        c.table("clinic.core.hutch_inspection"),
        c.table("clinic.core.hutch_inspection_staging"),
        c.table("clinic.core.prod_hutch_inspection"),
        c.table("clinic.core.staging_hutch_inspection_log"),
        c.table("clinic.core.hutch_audit_inspection_log"),
        c.table("clinic.hutch_inspection.t8", name="ledger_t8"),
    ]
    weaker = [
        c.table("clinic.core.hutcn_inspecton"),
        c.table("clinic.core.hutch_rollup"),
        c.table("clinic.core.ledger_t9", description="Hutch inspection outcomes."),
    ]
    c.tier(
        "name-tiers-exact-then-prefix", "hutch inspection", orderedContains=hutch[:2]
    )
    c.tier("name-tiers-all-words", "hutch inspection", containsInTop=_top(hutch[:5]))
    c.tier("name-tiers-path-match", "hutch inspection", containsInTop=_top(hutch))
    c.tier(
        "name-tiers-path-over-any-word",
        "hutch inspection",
        candidateUrns=[hutch[5]] + weaker,
        exactTopHit=hutch[5],
    )
    lower_case = c.table("shop.core.perch_count")
    upper_case = c.table("shop.legacy.PERCH_COUNT")
    c.tier(
        "same-case-first-lower", "perch_count", orderedContains=[lower_case, upper_case]
    )
    c.tier(
        "same-case-first-upper", "PERCH_COUNT", orderedContains=[upper_case, lower_case]
    )
    nestbox_term = "urn:li:glossaryTerm:petshop.nestbox"
    c.proposals.append(
        mcp(
            nestbox_term,
            "glossaryTermInfo",
            {
                "name": "Nestbox",
                "definition": "A box a bird nests in.",
                "termSource": "INTERNAL",
            },
        )
    )
    c.table("shop.core.NESTBOX")
    c.tier(
        "glossary-term-exact-first",
        "nestbox",
        entity_types=["dataset", "glossaryTerm"],
        exactTopHit=nestbox_term,
    )


def _tier_partial_names(c: _TierCatalog) -> None:
    # Which names a query reaches, whatever joins their words. The names are the first
    # results, above every asset that only mentions a word elsewhere.
    names = {
        "weekly": "burrow_totals_weekly",
        "daily": "daily_burrow_totals",
        "ledger": "Burrow Totals Ledger",
        "hyphen": "burrow-totals-archive",
        "digits_snake": "7031_forage_plan",
        "digits_spaced": "7031 Forage",
        "accented": "Café Perches",
        "letter_digit": "q7_report",
        "accented_snake": "café_perches_daily",
        "digits_pair": "7031_7032_plan",
    }
    named = {key: c.table(f"checks.c_{key}", name=name) for key, name in names.items()}
    burrow = [named[key] for key in ("weekly", "daily", "ledger", "hyphen")]
    cafe = [named["accented"], named["accented_snake"]]
    for query_id, query, expected in (
        ("underscore-joined", "burrow_totals", burrow),
        ("spaced", "burrow totals", burrow),
        ("hyphenated", "burrow-totals", burrow),
        ("inner-word", "totals", burrow),
        (
            "digits",
            "7031",
            [named["digits_snake"], named["digits_spaced"], named["digits_pair"]],
        ),
        (
            "word-after-digits",
            "forage",
            [named["digits_snake"], named["digits_spaced"]],
        ),
        ("unaccented-query", "cafe", cafe),
        ("accented-query", "café", cafe),
        ("letter-and-digit", "q7", [named["letter_digit"]]),
        ("unaccented-words", "cafe perches", cafe),
        ("digit-words", "7031 7032", [named["digits_pair"]]),
    ):
        c.tier(f"partial-name-{query_id}", query, containsInTop=_top(expected))


def _tier_column_properties(c: _TierCatalog) -> None:
    # A dataset's name comes before a dataset matched by its business name. A value
    # set on a column belongs to the column: it does not lift the column's dataset.
    by_name = c.table("shop.tack.saddle_girth_rack", columns=["c1"])
    by_property = c.table("shop.tack.ledger_b", business="saddle girth stock")
    c.tier(
        "dataset-name-over-alternative-name",
        "saddle girth",
        candidateUrns=[by_name, by_property],
        orderedContains=[by_name, by_property],
    )
    gill_name = c.table("shop.tack.gill_logs")
    gill_column_property = c.table("shop.tack.ledger_e", columns=["oxygen"])
    c.column(gill_column_property, "oxygen", business="gill")
    c.flood(
        "column-alternative-name-does-not-lift-its-dataset",
        "gill",
        candidateUrns=[gill_name, gill_column_property],
        orderedContains=[gill_name],
    )


def _tier_adjacent_words(c: _TierCatalog) -> None:
    # A name that holds the query's words next to each other, in the order typed, comes
    # before one that holds the same words with others between them. No name here starts with the query,
    # so the pairs differ only in where the words sit. The same holds for a value of the
    # alternative name. The pair that holds them with other words between sorts first by URN and is
    # no longer than the other, so only a tier for adjacent words puts it second.
    cases = (
        (
            "spaced-name",
            "gecko basking",
            c.table("shop.den.ledger_g", "Evening Gecko Basking Daily Log"),
            c.table("shop.den.ledger_f", "Evening Gecko Heat Basking Log"),
        ),
        (
            "alternative-name",
            "otter slide",
            c.table("shop.den.ledger_i", business="Seasonal Otter Slide Report"),
            c.table("shop.den.ledger_h", business="Seasonal Otter Water Slide Report"),
        ),
    )
    for query_id, query, together, between in cases:
        c.tier(
            f"adjacent-words-{query_id}",
            query,
            candidateUrns=[together, between],
            orderedContains=[together, between],
        )


def _tier_exact_then_prefix(c: _TierCatalog) -> None:
    # A name equal to the query comes before every name that starts with it and goes on, and
    # those before a name that holds them with other words between. The same for an alternative name,
    # written with spaces or joined by underscores, and for the query typed either way.
    # Each property chain is in reverse URN order, so a tie cannot pass it.
    names = [
        # The exact-as-typed case defines this dataset.
        dataset_urn("petshop", "shop.den.big_dog"),
        c.table("shop.den.big_dog_walks"),
        c.table("shop.den.big_green_dog_walks"),
    ]
    spaced_names = [
        c.table("shop.den.ledger_s", "big dog"),
        c.table("shop.den.ledger_r", "big dog walks"),
        dataset_urn("petshop", "shop.den.big_green_dog_walks"),
    ]
    alternative_names = [
        c.table("shop.den.ledger_l", business="Big Dog"),
        c.table("shop.den.ledger_k", business="Big Dog Walks"),
        c.table("shop.den.ledger_j", business="Big Green Dog Walks"),
    ]
    underscore_alternative_names = [
        c.table("shop.den.ledger_o", business="big_dog"),
        c.table("shop.den.ledger_n", business="big_dog_walks"),
        c.table("shop.den.ledger_m", business="big_green_dog_walks"),
    ]
    chains = (
        ("names", "big dog", names),
        ("names-underscore-query", "big_dog", names),
        ("spaced-names", "big dog", spaced_names),
        ("spaced-names-underscore-query", "big_dog", spaced_names),
        ("alternative-names", "big dog", alternative_names),
        ("alternative-names-underscore-query", "big_dog", alternative_names),
        (
            "underscore-alternative-names-spaced-query",
            "big dog",
            underscore_alternative_names,
        ),
        (
            "underscore-alternative-names-underscore-query",
            "big_dog",
            underscore_alternative_names,
        ),
    )
    for query_id, query, chain in chains:
        c.tier(
            f"exact-then-prefix-{query_id}",
            query,
            candidateUrns=chain,
            orderedContains=chain,
        )


def _tier_overlap(c: _TierCatalog) -> None:
    # Values of different alternative-name properties on one asset, or equal values on
    # different assets. Where a tie would pass a probe by URN order, the asset expected
    # first has the URN that sorts last.
    # No single value has both words, so the asset is an any-word match and no more.
    one_value = c.table("shop.overlap.t1_b", "ovl_t1b", business="Amber Lazy Falcon")
    split = c.table(
        "shop.overlap.t1_a", "ovl_t1a", business="Amber Cat", sku="Lazy Falcon"
    )
    c.tier(
        "alternative-names-words-across-values",
        "amber falcon",
        candidateUrns=[one_value, split],
        orderedContains=[one_value, split],
    )
    # Words next to each other count inside one value, not across the end of one value
    # and the start of another.
    adjacent = c.table(
        "shop.overlap.t2_b", "ovl_t2b", business="Very Cobalt Heron House"
    )
    span = c.table(
        "shop.overlap.t2_a", "ovl_t2a", business="Very Cobalt", sku="Heron House"
    )
    c.tier(
        "alternative-names-adjacent-words-in-one-value",
        "cobalt heron",
        candidateUrns=[adjacent, span],
        orderedContains=[adjacent, span],
    )
    # An exact value and an all-words value on one asset: the asset is an exact match.
    both = c.table(
        "shop.overlap.t3_b", "ovl_t3b", business="Jade Otter", sku="Jade Big Otter"
    )
    prefix_only = c.table("shop.overlap.t3_a", "ovl_t3a", business="Jade Otter Log")
    c.tier(
        "alternative-name-exact-and-all-words-on-one-asset",
        "Jade Otter",
        candidateUrns=[both, prefix_only],
        orderedContains=[both, prefix_only],
    )
    # An exact match on the second property is above a prefix or an all-words match on
    # the first, and below an exact match on the first.
    first_exact = c.table("shop.overlap.t4_d", "ovl_t4d", business="Ruby Lynx")
    second_exact = c.table("shop.overlap.t4_c", "ovl_t4c", sku="Ruby Lynx")
    first_prefix = c.table("shop.overlap.t4_b", "ovl_t4b", business="Ruby Lynx Baz")
    first_all_words = c.table("shop.overlap.t4_a", "ovl_t4a", business="Ruby Big Lynx")
    chain = [first_exact, second_exact, first_prefix, first_all_words]
    c.tier(
        "alternative-name-exact-on-second-over-prefix-on-first",
        "Ruby Lynx",
        candidateUrns=chain,
        orderedContains=chain,
    )
    # The same value in two properties, on two assets: the properties' order decides.
    in_first = c.table("shop.overlap.t6_b", "ovl_t6b", business="Opal Wren")
    in_third = c.table("shop.overlap.t6_a", "ovl_t6a", alias="Opal Wren")
    c.tier(
        "alternative-name-same-value-two-properties",
        "Opal Wren",
        candidateUrns=[in_first, in_third],
        orderedContains=[in_first, in_third],
    )


def _tier_many_properties(c: _TierCatalog) -> None:
    # With 100 alternative-name properties the template still has one exact tier for each
    # of the first few and one shared tier for all the others. An exact match on the 57th
    # property's value ranks above a prefix match on a name, and that above a prefix match
    # on the 100th property's value.
    shared_exact = c.table("shop.labels.ledger_p", labels={57: "Quokka Ledger"})
    name_prefix = c.table("shop.labels.ledger_a", "Quokka Ledger Archive")
    shared_prefix = c.table(
        "shop.labels.ledger_b", labels={100: "Quokka Ledger Extract"}
    )
    chain = [shared_exact, name_prefix, shared_prefix]
    c.tier(
        "many-alternative-names-shared-exact",
        "Quokka Ledger",
        candidateUrns=chain,
        orderedContains=chain,
    )
    # A property inside the own-tier limit keeps its place above the shared tier. The
    # asset in the shared tier sorts first by URN, so a tie cannot pass the probe.
    own_tier = c.table("shop.labels.roster_z", labels={4: "Wombat Roster"})
    shared_tier = c.table("shop.labels.roster_a", labels={57: "Wombat Roster"})
    c.tier(
        "many-alternative-names-own-tier-first",
        "Wombat Roster",
        candidateUrns=[own_tier, shared_tier],
        orderedContains=[own_tier, shared_tier],
    )
    # Two shared properties on one asset, each with one of the query's words. No single
    # value has both words, so the asset is an any-word match and ranks below the asset
    # whose one value has both. It sorts first by URN, so a tie cannot pass the probe.
    one_value = c.table("shop.labels.perch_b", labels={57: "Slate Quiet Perch"})
    split = c.table("shop.labels.perch_a", labels={57: "Slate Cat", 58: "Quiet Perch"})
    c.tier(
        "many-alternative-names-words-across-shared-values",
        "slate perch",
        candidateUrns=[one_value, split],
        orderedContains=[one_value, split],
    )


def _tier_name_order(c: _TierCatalog) -> None:
    # Checks that hold for any query, on the long-tail catalog of the core pack and under
    # the stored template. The test reads them from the names each result matched on: an
    # exact match first, name matches in tier order, no column-only result above a name
    # match, the same case first among exact matches, and for a dotted query the asset
    # whose path ends with it first.
    for query in NAME_ORDER_QUERIES:
        checks = ["exact-first", "tiers-in-order", "columns-last", "same-case-first"]
        if "." in query:
            checks.append("path-first")
        slug = re.sub(r"[^a-z0-9]+", "-", query.lower()).strip("-")
        c.check(
            "name-order",
            f"{slug}-uppercase" if query.isupper() else slug,
            query,
            entity_types=NAME_ORDER_TYPES,
            nameOrder=checks,
        )
    # Orders the long-tail catalog is known by. A value is matched as part of a URN.
    exact_actionitems = "collaborative_actionitems,"
    known = (
        (
            "known-pet-profiles",
            "pet profiles",
            {"orderedContains": ["pet_profiles"] * 2},
        ),
        (
            "known-pet-profile",
            "pet profile",
            {
                "orderedContains": ["urn:li:dashboard:(looker,dashboards.14)"],
                "containsInTop": {"n": 10, "values": ["pet_profiles"]},
            },
        ),
        (
            "known-partly-qualified",
            "analytics.pet_details",
            {"orderedContains": ["long_tail_companions.analytics.pet_details"] * 2},
        ),
        (
            "known-exact-before-old",
            "collaborative actionitems",
            {"orderedContains": [exact_actionitems] * 3},
        ),
        (
            "known-customer-orders",
            "customer orders",
            {"orderedContains": ["customer_orders,"]},
        ),
        # A title only a chart or only a dashboard has still brings that asset back.
        ("known-chart-title", "Sessions Today", {"present": ["urn:li:chart:"]}),
        ("known-dashboard-title", "Business Pulse", {"present": ["urn:li:dashboard:"]}),
    )
    for query_id, query, conditions in known:
        c.check(
            "name-order",
            query_id,
            query,
            entity_types=NAME_ORDER_TYPES,
            **conditions,
        )


def _tier_several_properties(c: _TierCatalog) -> None:
    # More than one alternative name. Each is a tier of its own, in the order the
    # template lists them, and all of them are above a name that only starts with the query.
    wheel = c.table("shop.core.wheel_ledger", alias="Hamster Wheel Sales")
    for i in range(60):
        c.table(f"shop.sales.hamster_wheel_sales_{i}")
    c.flood(
        "second-alternative-name-exact-over-name-prefix",
        "hamster wheel sales",
        exactTopHit=wheel,
    )
    restock = c.table("shop.core.restock_master", sku="SKU-4471")
    for i in range(60):
        c.table(
            f"shop.stock.sku_4471_restock_{i}",
            description=f"Restock for SKU-4471, batch {i}.",
        )
    c.flood("identifier-alternative-name-exact", "SKU-4471", exactTopHit=restock)
    roost = [
        c.table("shop.core.dataset_ar", business="Aviary Roost"),
        c.table("shop.core.dataset_arp", business="Aviary Roost Plan"),
    ]
    for i in range(60):
        c.table(f"shop.reports.roost_report_{i}")
    c.flood(
        "alternative-name-exact-then-prefix-over-any-word",
        "aviary roost",
        orderedContains=roost,
    )
    leash = [
        c.table(
            "shop.core.leash_by_business_name", name="stock_a", business="Leash Kit"
        ),
        c.table("shop.core.leash_by_sku", name="stock_b", sku="Leash Kit"),
        c.table("shop.core.leash_by_alias", name="stock_c", alias="Leash Kit"),
    ]
    c.tier("alternative-name-priority", "leash kit", orderedContains=leash)
    chewtoy = [
        c.table("shop.core.toy_a", business="Chewtoy"),
        c.table("shop.core.toy_b", sku="Chewtoy"),
        c.table("shop.core.toy_c", alias="Chewtoy"),
    ]
    for i in range(60):
        c.table(f"shop.toys.chewtoy_batch_{i}")
        c.proposals.append(
            mcp(
                f"urn:li:tag:chewtoy_{i}",
                "tagProperties",
                {"name": f"chewtoy_{i}", "description": "Chewtoy tag."},
            )
        )
        c.proposals.append(
            mcp(
                f"urn:li:chart:(petshop,chewtoy_sales_{i})",
                "chartInfo",
                {
                    "title": f"Chewtoy sales {i}",
                    "description": "Chewtoy sales.",
                    "lastModified": change_stamps(),
                },
            )
        )
    c.flood(
        "three-alternative-names-over-other-types",
        "chewtoy",
        entity_types=KEYWORD_ENTITY_TYPES,
        containsInTop=_top(chewtoy),
    )


def business_name_oriented_tiers_profile() -> tuple[
    list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]
]:
    """Definitions, catalog and judgments of the business-name-oriented-tiers profile.

    Each case has its own vocabulary, absent from the core pack, so a probe ranks only the
    assets written for it. Targets are the assets a probe names. Floods are the weaker
    matches that must stay below them.
    """
    definitions = platform_mcp("petshop", bootstrap_platform_aspects())
    for urn, qualified_name, display in (
        (BUSINESS_NAME_PROPERTY, "petshop.businessName", "Business name"),
        (SKU_PROPERTY, "petshop.sku", "SKU"),
        (ALIAS_PROPERTY, "petshop.alias", "Alias"),
        *(
            (label_property(n), f"petshop.label_{n:03}", f"Label {n}")
            for n in range(4, ALTERNATIVE_NAME_PROPERTY_COUNT + 1)
        ),
    ):
        definitions.append(
            mcp(
                urn,
                "propertyDefinition",
                {
                    "qualifiedName": qualified_name,
                    "displayName": display,
                    "valueType": "urn:li:dataType:datahub.string",
                    "entityTypes": [
                        "urn:li:entityType:datahub.dataset",
                        "urn:li:entityType:datahub.schemaField",
                    ],
                    "cardinality": "SINGLE",
                    # Indexed, and left out of the default query: the template names
                    # each property. Three more default fields also push a long core
                    # benchmark query past the engine's clause limit.
                    # user_defined_1 is the one field the template reads for the
                    # properties past the own-tier limit.
                    "searchConfiguration": {
                        "queryByDefault": False,
                        "copyTo": ["user_defined_1"],
                    },
                },
            )
        )
    definitions.append(
        mcp(
            TIER_TEMPLATE,
            "searchTemplateProperties",
            business_name_oriented_tiers_template(),
        )
    )

    catalog = _TierCatalog()
    for case in (
        _tier_exact_as_typed,
        _tier_all_tiers,
        _tier_single_word,
        _tier_overflow,
        _tier_deep_flood,
        _tier_deep_flood_across_separators,
        _tier_deep_flood_every_tier,
        _tier_exact_value,
        _tier_name_over_property,
        _tier_columns,
        _tier_stem_flood,
        _tier_short_parts,
        _tier_edited_name,
        _tier_no_name_aspect,
        _tier_name_tiers,
        _tier_partial_names,
        _tier_column_properties,
        _tier_adjacent_words,
        _tier_exact_then_prefix,
        _tier_several_properties,
        _tier_overlap,
        _tier_many_properties,
        _tier_name_order,
    ):
        case(catalog)
    return definitions, catalog.proposals, catalog.judgments


def write_business_name_oriented_tiers_profile(directory: Path) -> None:
    definitions, proposals, judgments = business_name_oriented_tiers_profile()
    write_json(directory / TIER_DEFINITIONS_SHARD, definitions)
    write_json(directory / TIER_SHARD, proposals)
    write_json(
        directory / f"index.{TIER_PROFILE}.json",
        {
            "version": "1",
            "files": [
                # The property definitions have to commit before the assignments.
                {"path": TIER_DEFINITIONS_SHARD, "wait_for_completion": True},
                {"path": TIER_SHARD},
            ],
        },
    )
    write_json(
        directory / f"judgments.{TIER_PROFILE}.json",
        {"groups": list(TIER_GROUPS), "judgments": judgments},
    )


def validate_business_name_oriented_tiers_profile(directory: Path) -> None:
    core = {
        proposal["entityUrn"]
        for proposals in load_mcps(directory).values()
        for proposal in proposals
    }
    index = json.loads((directory / f"index.{TIER_PROFILE}.json").read_text())
    seen: set[str] = set()
    for entry in index["files"]:
        for proposal in json.loads((directory / entry["path"]).read_text()):
            seen.add(proposal["entityUrn"])
    if seen & core:
        raise AssertionError(
            "The business-name-oriented-tiers profile rewrites core pack entities"
        )
    profile = json.loads((directory / f"judgments.{TIER_PROFILE}.json").read_text())
    ids = [judgment["id"] for judgment in profile["judgments"]]
    if len(ids) != len(set(ids)):
        raise AssertionError(
            "The business-name-oriented-tiers profile repeats a judgment id"
        )
    for judgment in profile["judgments"]:
        if judgment["group"] not in TIER_GROUPS:
            raise AssertionError(f"Unknown group {judgment['group']}")
        if judgment["group"] == "name-order":
            # These run on the core pack's long-tail catalog and name its assets in part.
            continue
        named = list(judgment.get("candidateUrns") or [])
        named += judgment.get("orderedContains") or []
        named += (judgment.get("containsInTop") or {}).get("values") or []
        if judgment.get("exactTopHit"):
            named.append(judgment["exactTopHit"])
        for tier in judgment.get("tiers") or []:
            named += tier["urns"]
        for urn in named:
            # A probe names an asset by its URN or by a part of one.
            if not any(urn in loaded for loaded in seen):
                raise AssertionError(f"{judgment['id']} names unloaded {urn}")


def generate(root: Path | None = None) -> Path:
    gc.disable()
    root = root or repo_root()
    directory = pack_dir(root)
    directory.mkdir(parents=True, exist_ok=True)
    source = directory / "source/cranfield"
    documents = parse_cranfield_documents(source / "cran.all.1400")
    queries = parse_cranfield_queries(source / "cran.qry")
    qrels = parse_qrels(source / "cranqrel")
    if len(documents) != 1400 or len(queries) != 225:
        raise AssertionError(
            "Cranfield source did not parse to 1400 documents and 225 queries"
        )

    cranfield_mcps: list[dict[str, Any]] = []
    for document in documents:
        _urn, proposals = cranfield_dataset(document)
        cranfield_mcps.extend(proposals)

    timeseries = directory / TIMESERIES_SHARD
    if not timeseries.is_file():
        raise AssertionError(
            f"{TIMESERIES_SHARD} is the longtail-ecommerce profile shard. "
            "It is not rebuilt from an Elasticsearch snapshot."
        )
    business_path = directory / BUSINESS_SHARD
    if not business_path.is_file():
        raise AssertionError(
            f"{BUSINESS_SHARD} is the longtail-ecommerce catalog. "
            "It is not rebuilt from the ecommerce snapshot."
        )
    business = json.loads(business_path.read_text())
    profile = json.loads(timeseries.read_text())
    property_definitions = take_property_definitions(directory, business + profile)
    if any(proposal["aspectName"] == "propertyDefinition" for proposal in business):
        business = without_property_definitions(business)
        write_catalog(business_path, business)
    if any(proposal["aspectName"] == "propertyDefinition" for proposal in profile):
        write_catalog(timeseries, without_property_definitions(profile))
        profile = without_property_definitions(profile)
    imported = imported_proposals(business)

    platforms = {"cranfield", "catalogprobe", "ranking"}
    platforms.update(platform for platform, _ in QUICKSTART_SEARCH_DATASETS)
    for proposal in business + profile:
        platform = platform_name(proposal["entityUrn"])
        if platform:
            platforms.add(platform)

    probe_mcps, probe_judgments = catalog_probes()
    id_mcps, id_judgments = exact_id_probes()
    email_mcps, email_judgments = email_lookup_probes()
    probe_mcps = probe_mcps + id_mcps + email_mcps
    probe_judgments = probe_judgments + id_judgments + email_judgments
    fuzzy_mcps, fuzzy_judgments = fuzzy_probes()
    probe_judgments = probe_judgments + fuzzy_judgments
    ranking_mcps, interactive_ranking_judgments = interactive_ranking_probes()
    boost_mcps, boost_judgments = entity_weight_probes(imported)
    semantic_mcps, semantic_judgment = semantic_documents()
    benchmark = []
    for query in queries:
        grades = [
            {
                "urn": dataset_urn("cranfield", f"cranfield.{doc_id}"),
                "relevance": relevance,
            }
            for doc_id, relevance in qrels.get(query["id"], [])
        ]
        benchmark.append(
            {
                "id": f"cranfield-{query['id']}",
                "group": "benchmark",
                "query": query["text"],
                "surfaces": ["keyword"],
                "entityTypes": ["dataset"],
                "grades": grades,
            }
        )

    shards = {
        # Assignments sit later in the business shard, which is ingested
        # asynchronously. The definitions have to commit first or those writes
        # are rejected as unknown properties.
        "01-definitions.json": definitions(platforms) + property_definitions,
        "02-cranfield-datasets.json": cranfield_mcps,
        "05-catalog-probes.json": probe_mcps
        + ranking_mcps
        + boost_mcps
        + quickstart_search_mcps(),
        "06-semantic-probes.json": semantic_mcps,
        FUZZY_PROBE_SHARD: fuzzy_mcps,
    }
    index = {
        "version": "1",
        "files": [
            {"path": "01-definitions.json", "wait_for_completion": True},
            {"path": "02-cranfield-datasets.json"},
            {"path": BUSINESS_SHARD},
            {"path": TIMESERIES_SHARD},
            {"path": "05-catalog-probes.json"},
            {"path": "06-semantic-probes.json"},
            {"path": FUZZY_PROBE_SHARD},
            # Pack data. The generator does not rebuild this shard.
            {"path": "08-stage2-default.json", "wait_for_completion": True},
        ],
    }
    for name, payload in shards.items():
        write_json(directory / name, payload)
    write_json(directory / "index.json", index)
    judgments: dict[str, Any] = {
        "referenceTimestamp": PACK_TIME,
        "floors": {
            # Template path is the fulltext soft description match. The Java builder
            # floor is lower: with templates skipped, the light-then-full cascade
            # still serves the light query for these questions.
            "elasticsearch": {
                "benchmarkNdcgAt10": 0.31,
                "javaBuilderBenchmarkNdcgAt10": 0.20,
                # 0.75 fails when one currently perfect catalog query drops out of
                # the top 10. 0.76 is tight against queries already in the 0.61-0.82 band.
                "longtailEcommerceNdcgAt10": 0.75,
                "javaBuilderLongtailEcommerceNdcgAt10": 0.72,
            },
            "opensearch": {
                "benchmarkNdcgAt10": 0.31,
                "javaBuilderBenchmarkNdcgAt10": 0.20,
                "longtailEcommerceNdcgAt10": 0.75,
                "javaBuilderLongtailEcommerceNdcgAt10": 0.72,
            },
        },
        "judgments": benchmark
        + longtail_judgments()
        + ranking_judgments()
        + interactive_ranking_judgments
        + probe_judgments
        + shared_label_judgments()
        + quickstart_search_judgments()
        + boost_judgments
        + [semantic_judgment],
    }
    write_json(directory / "judgments.json", judgments)
    write_business_name_oriented_tiers_profile(directory)
    kept = sum(
        len(json.loads((directory / name).read_text())) for name in LONG_TAIL_SHARDS
    )
    counts = Counter(item["group"] for item in judgments["judgments"])
    print(
        f"Wrote search-quality pack to {directory} "
        f"mcps={sum(len(items) for items in shards.values()) + kept} judgments={counts}"
    )
    validate_pack(directory)
    return directory


if __name__ == "__main__":
    generate()
