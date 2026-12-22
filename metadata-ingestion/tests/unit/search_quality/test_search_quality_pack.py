import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from generate_search_quality_pack import (
    ALTERNATIVE_NAME_PROPERTIES,
    OWN_TIER_LIMIT,
    TIER_DEFINITIONS_SHARD,
    TIER_GROUPS,
    TIER_PROFILE,
    TIER_SHARD,
    bootstrap_platform_aspects,
    business_name_oriented_tiers_profile,
    business_name_oriented_tiers_template,
    cranfield_relevance,
    pack_dir,
    parse_cranfield_queries,
    parse_qrels,
    validate_pack,
)


def test_pack_judgments_reference_datapack_entities() -> None:
    validate_pack(pack_dir())
    definitions = json.loads((pack_dir() / "01-definitions.json").read_text())
    property_definition = next(
        item
        for item in definitions
        if item["entityUrn"] == "urn:li:structuredProperty:catalogProbeTier"
    )
    assert (
        property_definition["aspect"]["json"]["valueType"]
        == "urn:li:dataType:datahub.string"
    )


def test_bootstrap_platforms_keep_registry_info() -> None:
    definitions = json.loads((pack_dir() / "01-definitions.json").read_text())
    bootstrap = bootstrap_platform_aspects()
    matched = set()
    for item in definitions:
        if item["aspectName"] != "dataPlatformInfo":
            continue
        name = item["entityUrn"].removeprefix("urn:li:dataPlatform:")
        assert item["changeType"] == "CREATE"
        assert item["headers"] == {"If-None-Match": "*"}
        expected = bootstrap.get(name)
        if expected is None:
            assert "logoUrl" not in item["aspect"]["json"]
            continue
        assert item["aspect"]["json"] == expected
        assert expected["logoUrl"]
        matched.add(name)
    assert matched == {
        "bigquery",
        "dbt",
        "hdfs",
        "hive",
        "kafka",
        "looker",
        "mongodb",
        "postgres",
        "powerbi",
        "s3",
        "sagemaker",
        "sigma",
        "snowflake",
        "tableau",
    }
    assert all(
        item["changeType"] == "UPSERT"
        for item in definitions
        if item["aspectName"] != "dataPlatformInfo"
    )


def test_every_benchmark_query_joins_to_its_judgments() -> None:
    """Guard the cran.qry to cranqrel join.

    cran.qry labels queries with the original Cranfield numbers, which skip values
    and reach 365, while cranqrel numbers the same queries 1..225 by position.
    Joining on the label silently grades each query against a different query.
    """
    source = pack_dir() / "source/cranfield"
    queries = parse_cranfield_queries(source / "cran.qry")
    qrels = parse_qrels(source / "cranqrel")

    assert [query["id"] for query in queries] == [str(index) for index in range(1, 226)]
    assert all(query["id"] in qrels for query in queries)
    assert sum(len(qrels[query["id"]]) for query in queries) == sum(
        len(entries) for entries in qrels.values()
    )

    judgments = json.loads((pack_dir() / "judgments.json").read_text())
    benchmark = [
        item for item in judgments["judgments"] if item["group"] == "benchmark"
    ]
    assert all(
        any(grade["relevance"] > 0 for grade in item["grades"]) for item in benchmark
    )


def test_longtail_catalog_judgments_cover_the_catalog_scenarios() -> None:
    judgments = json.loads((pack_dir() / "judgments.json").read_text())
    longtail = [
        item for item in judgments["judgments"] if item["group"] == "longtail-ecommerce"
    ]
    assert [item["id"] for item in longtail] == [
        "longtail-ecommerce-pet-profiles",
        "longtail-ecommerce-qualified-orders",
        "longtail-ecommerce-lifetime-value",
        "longtail-ecommerce-customer-description",
        "longtail-ecommerce-monthly-adoption",
        "longtail-ecommerce-shipping",
        "longtail-ecommerce-pet-adoptions-domain",
        "longtail-ecommerce-repeat-purchase",
        "longtail-ecommerce-dogs-in-movies",
        "longtail-ecommerce-return-window",
        "longtail-ecommerce-identifier",
        "longtail-ecommerce-column-identifier",
        "longtail-ecommerce-pii-tag",
        "longtail-ecommerce-campaign-dashboard",
        "longtail-ecommerce-duplicate-charts",
        "longtail-ecommerce-schema-name",
        "longtail-ecommerce-quoted-title",
        "longtail-ecommerce-case",
        "longtail-ecommerce-quoted-identifier",
        "longtail-ecommerce-quoted-description",
        "longtail-ecommerce-typo",
        "longtail-ecommerce-column-prefix",
        "longtail-ecommerce-extra-token",
        "longtail-ecommerce-business-label",
        "longtail-ecommerce-structured-property-string",
        "longtail-ecommerce-structured-property-urn",
        "longtail-ecommerce-structured-property-boost",
    ]
    keyword_probes = [
        item for item in judgments["judgments"] if item["group"] == "keyword-probe"
    ]
    assert [item["id"] for item in keyword_probes] == [
        "ranking-pet-profiles",
        "ranking-pet-profile",
        "ranking-return-rate",
        "ranking-partial-pet-details",
        "ranking-collaborative-actionitems",
        "ranking-customer-orders",
        "ranking-row-count",
        "ranking-lineage-pet-profiles",
        "ranking-pet-profiles-identifier",
        "ranking-pet-profiles-case",
        "ranking-pet-profiles-quoted",
        "ranking-pii",
        "ranking-campaign-adoptions",
        "ranking-shipping-quoted",
        "interactive-list-personal-owner",
        "interactive-list-personal-owner-other-viewer",
        "interactive-list-group-owner",
        "interactive-list-group-owner-other-viewer",
        "interactive-list-catalog-completeness",
        "interactive-list-usage-percentile",
        "catalog-exact-name",
        "catalog-typo",
        "catalog-synonym",
        "catalog-quoted",
        "catalog-property",
        "identity-name-qualified-parity",
        "identity-name-id-parity",
        "identity-bounded-qualified-path",
        "identity-earlier-qualified-segment",
        "description-contain-stacked-token",
        "shared-token-name",
        "shared-token-name-quoted",
        "ui-filter-full-names",
        "ui-filter-shared-token",
        "tag-four-part-name",
        "exact-dataset-id",
        "corpuser-email-address",
        "corpuser-email-local",
        "fuzzy-name-one-edit",
        "fuzzy-name-two-edits",
        "fuzzy-long-every-word-typo",
        "fuzzy-long-typo-beside-hits",
        "fuzzy-id-typo",
        "fuzzy-delimited-suffix",
        "fuzzy-delimited-four-words",
        "fuzzy-delimited-digit-run",
        "fuzzy-short-acronym",
        "label-tool",
        "label-id",
        "label-text",
        "label-description",
        "label-name",
        "label-custom-properties",
    ]
    for item in longtail:
        grades = [grade["relevance"] for grade in item["grades"]]
        assert 4 in grades
        assert all(1 <= grade <= 4 for grade in grades)
        assert item["surfaces"] == ["keyword"]
    customers = {
        platform: (
            "urn:li:dataset:(urn:li:dataPlatform:"
            f"{platform},calm-pagoda-323403.jaffle_shop.customers,PROD)"
        )
        for platform in ("bigquery", "dbt", "postgres")
    }

    def grade(query_id: str, urn: str) -> int:
        item = next(row for row in longtail if row["id"] == query_id)
        return next(
            entry["relevance"] for entry in item["grades"] if entry["urn"] == urn
        )

    for query_id in (
        "longtail-ecommerce-lifetime-value",
        "longtail-ecommerce-column-identifier",
        "longtail-ecommerce-column-prefix",
    ):
        assert grade(query_id, customers["bigquery"]) == 4
        assert grade(query_id, customers["dbt"]) == 4
        assert grade(query_id, customers["postgres"]) == 4
    assert grade("longtail-ecommerce-customer-description", customers["bigquery"]) == 2
    pet_profile = next(
        item for item in keyword_probes if item["id"] == "ranking-pet-profile"
    )
    assert "dashboards.14" not in json.dumps(pet_profile)
    assert pet_profile["containsInTop"] == {
        "n": 5,
        "values": ["pet_profiles", "pet_profiles"],
    }
    exact_name_tables = [
        "dbt,long_tail_companions.adoption.pet_profiles",
        "mongodb,adoption.pet_profiles",
        "snowflake,long_tail_companions.adoption.pet_profiles",
    ]
    pet_profiles = next(
        item for item in keyword_probes if item["id"] == "ranking-pet-profiles"
    )
    assert pet_profiles["orderedContains"] == ["pet_profiles"]
    assert pet_profiles["containsInTop"] == {"n": 5, "values": exact_name_tables}
    quoted = next(
        item for item in keyword_probes if item["id"] == "ranking-pet-profiles-quoted"
    )
    assert "orderedContains" not in quoted
    assert quoted["containsInTop"] == {"n": 4, "values": exact_name_tables}
    pet_details = next(
        item for item in keyword_probes if item["id"] == "ranking-partial-pet-details"
    )
    assert "orderedContains" not in pet_details
    assert pet_details["containsInTop"] == {
        "n": 5,
        "values": ["dbt,long_tail_companions.analytics.pet_details"],
    }
    identity_parity = next(
        item
        for item in keyword_probes
        if item["id"] == "identity-name-qualified-parity"
    )
    assert identity_parity["containsInTop"] == {
        "n": 3,
        "values": [
            "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,identity_name_only,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,identity_name_and_qualified,PROD)",
        ],
    }
    identity_id_parity = next(
        item for item in keyword_probes if item["id"] == "identity-name-id-parity"
    )
    assert identity_id_parity["entityTypes"] == ["dataFlow"]
    assert identity_id_parity["scoreRatioAtMost"] == {
        "max": 1.02,
        "numerator": "urn:li:dataFlow:(catalogprobe,identityprobe_parity,prod)",
        "denominator": "urn:li:dataFlow:(catalogprobe,flow_name_only,prod)",
    }
    assert next(item for item in keyword_probes if item["id"] == "label-tool")[
        "expectNoHits"
    ]
    identity_path = next(
        item
        for item in keyword_probes
        if item["id"] == "identity-bounded-qualified-path"
    )
    assert identity_path["rankAbove"] == {
        "urn": "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,identity_path,PROD)",
        "above": [
            "urn:li:dataset:(urn:li:dataPlatform:catalogprobe,identity_path_partial,PROD)"
        ],
    }
    boosts = [
        item for item in judgments["judgments"] if item["group"] == "entity-boost"
    ]
    assert [item["id"] for item in boosts] == [
        "entity-boost-glossary-term",
        "entity-boost-glossary-node",
        "entity-boost-domain",
    ]
    term = boosts[0]
    assert "orderedContains" not in term
    assert boosts[1]["orderedContains"] == [
        "dataProduct:entityboost",
        "glossaryNode:entityboost",
    ]
    assert term["containsInTop"] == {
        "n": 3,
        "values": [
            "glossaryTerm:entityboost",
            "dataProduct:entityboost",
            "catalogprobe,entityboost",
        ],
    }
    assert "orderedContains" not in boosts[2]
    assert set(boosts[2]["present"]) == {
        "domain:entityboost",
        "dataProduct:entityboost",
    }
    searchable = [
        item for item in judgments["judgments"] if item["group"] == "entity-search"
    ]
    assert [item["id"] for item in searchable] == [
        "entity-search-user",
        "entity-search-group",
    ]
    assert all(item["exactTopHit"].startswith("urn:li:") for item in searchable)


def test_quickstart_search_judgments_are_recorded_not_gated() -> None:
    judgments = json.loads((pack_dir() / "judgments.json").read_text())
    quickstart = [
        item for item in judgments["judgments"] if item["group"] == "quickstart-search"
    ]
    assert [item["id"] for item in quickstart] == [
        "quickstart-sample-datasets",
        "quickstart-sample-across-entities",
    ]
    urns = [
        "urn:li:dataset:(urn:li:dataPlatform:kafka,SampleKafkaDataset,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleHdfsDataset,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)",
    ]
    for item in quickstart:
        assert item["query"] == "sample"
        assert item["surfaces"] == ["keyword"]
        assert item["containsInTop"] == {"n": 10, "values": urns}
    assert quickstart[0]["entityTypes"] == ["dataset"]
    assert quickstart[1]["entityTypes"] == []

    catalog_probes = json.loads((pack_dir() / "05-catalog-probes.json").read_text())
    names = {
        item["entityUrn"]: item["aspect"]["json"]["name"]
        for item in catalog_probes
        if item["aspectName"] == "datasetProperties" and item["entityUrn"] in urns
    }
    assert names == {
        urns[0]: "SampleKafkaDataset",
        urns[1]: "SampleHdfsDataset",
        urns[2]: "SampleHiveDataset",
    }


def test_cranfield_grades_invert_onto_a_gain_scale() -> None:
    assert cranfield_relevance(1) > cranfield_relevance(4) > 0
    assert cranfield_relevance(-1) == 0


def test_structured_property_judgments_cover_fulltext_probes() -> None:
    judgments = json.loads((pack_dir() / "judgments.json").read_text())
    structured = [
        item
        for item in judgments["judgments"]
        if item["group"] == "structured-property"
    ]
    assert [item["id"] for item in structured] == [
        "structured-property-string-opt-in",
        "structured-property-urn-opt-in",
        "structured-property-urn-opt-in-identity",
        "structured-property-string-opt-out-fulltext",
        "structured-property-urn-opt-out-fulltext",
        "structured-property-string-opt-out-filter",
        "structured-property-urn-opt-in-filter",
        "structured-property-urn-opt-out-filter",
        "structured-property-boosted-ranking",
        "structured-property-fulltext-token",
        "structured-property-fulltext-stem",
        "structured-property-fulltext-phrase",
        "structured-property-fulltext-case",
    ]
    by_id = {item["id"]: item for item in structured}
    for query_id in (
        "structured-property-string-opt-out-fulltext",
        "structured-property-urn-opt-out-fulltext",
    ):
        assert by_id[query_id]["expectNoHits"] is True
    filtered = by_id["structured-property-string-opt-out-filter"]
    assert filtered["query"] == "*"
    assert filtered["filter"] == {
        "field": "structuredProperties.packStringFilter",
        "condition": "EQUAL",
        "value": "packstringoptout",
    }
    assert filtered["exactTopHit"] == filtered["grades"][0]["urn"]
    for query_id in (
        "structured-property-fulltext-token",
        "structured-property-fulltext-stem",
        "structured-property-fulltext-phrase",
        "structured-property-fulltext-case",
    ):
        item = by_id[query_id]
        assert item["surfaces"] == ["keyword"]
        assert item["exactTopHit"]
        assert item["matchedFieldContains"] == {
            "value": "structuredProperties.catalogProbeTier",
            "hits": 1,
        }


def test_business_name_oriented_tiers_profile_matches_the_generator() -> None:
    definitions, proposals, judgments = business_name_oriented_tiers_profile()
    directory = pack_dir()
    assert json.loads((directory / TIER_DEFINITIONS_SHARD).read_text()) == definitions
    assert json.loads((directory / TIER_SHARD).read_text()) == proposals
    profile = json.loads((directory / f"judgments.{TIER_PROFILE}.json").read_text())
    assert profile["groups"] == list(TIER_GROUPS)
    assert profile["judgments"] == judgments


def test_deep_flood_walk_spans_thirty_pages_with_uneven_tiers() -> None:
    _, _, judgments = business_name_oriented_tiers_profile()
    walks = {judgment["id"]: judgment for judgment in judgments if "tiers" in judgment}
    walk = walks["tier-paging-deep-flood-pages-of-10"]
    sizes = [len(tier["urns"]) for tier in walk["tiers"]]
    urns = [urn for tier in walk["tiers"] for urn in tier["urns"]]
    assert len(urns) == len(set(urns))
    assert walk["wholeFlood"] and walk["pageSize"] == 10
    assert 30 <= walk["pages"] <= sum(sizes) // 10
    boundaries = [sum(sizes[: i + 1]) % 10 for i in range(len(sizes) - 1)]
    # Some tiers end on a page edge and some inside a page.
    assert 0 in boundaries and any(boundaries)
    assert walks["tier-paging-deep-flood-pages-of-20"]["tiers"] == walk["tiers"]


def test_profile_template_patterns_begin_with_the_typed_text() -> None:
    # A pattern that begins with a wildcard reads every value of its field. Every
    # pattern here begins with the query's first word, and no clause is a regexp.
    query = business_name_oriented_tiers_template()["query"]
    patterns = re.findall(r'"wildcard": \{"[^"]+": \{"value": "([^"]*)"', query)
    assert patterns
    assert query.count('"wildcard"') == len(patterns)
    for pattern in patterns:
        typed = next(
            variable
            for variable in ("{{separatedPattern}}", "{{normalizedKeyword}}")
            if pattern.startswith(variable)
        )
        assert pattern[len(typed) :] in ("", "*", "*.*"), pattern
    assert '"regexp"' not in query


def test_profile_template_keeps_the_as_typed_tiers() -> None:
    # The tiers that match by words stand beside the tiers that match the query as
    # typed, each inside the section its variable opens, so a query with no letter or
    # digit renders without them.
    query = business_name_oriented_tiers_template()["query"]
    assert '"_name": "tier:name-exact"' in query
    assert '"_name": "tier:name-exact-any-separator"' in query
    for found in re.finditer(r'"value": "[^"]*separatedPattern[^"]*"', query):
        opened = query.rfind("{{#separatedPattern}}", 0, found.start())
        closed = query.rfind("{{/separatedPattern}}", 0, found.start())
        assert opened > closed


def test_profile_template_does_not_grow_with_the_property_count() -> None:
    # 100 alternative-name properties, and tiers of their own for the first few only.
    # Every tier has its own score, so no property's tier overlaps the next tier.
    assert len(ALTERNATIVE_NAME_PROPERTIES) == 100
    query = business_name_oriented_tiers_template()["query"]
    tiers = re.findall(r'"_name": "tier:([^"]+)", "boost": (\d+)', query)
    own = [
        int(boost)
        for name, boost in tiers
        if name.startswith("alternative-name-exact-") and name[-1].isdigit()
    ]
    assert len(own) == OWN_TIER_LIMIT
    shared = int(dict(tiers)["alternative-name-exact-shared"])
    assert min(own) > shared > int(dict(tiers)["name-prefix"])
    for property_urn in ALTERNATIVE_NAME_PROPERTIES[OWN_TIER_LIMIT:]:
        assert property_urn not in query
