"""Inputs for the differential normalizer corpus.

``build_corpus()`` crosses schemes, host forms, ports and suffixes into addresses the
hand-written namespace vectors do not list one by one. The Python normalizer's output
for each is recorded in normalizer_corpus.json, and the Java normalizer must give the
same output. Regenerate the file from metadata-ingestion after changing either
normalizer on purpose:
``python -m tests.unit.connection_registry.normalizer_corpus > tests/unit/connection_registry/normalizer_corpus.json``
"""

import itertools
import json
from typing import List, Optional, Tuple

SCHEMES = (
    "postgres",
    "postgresql",
    "jdbc:postgresql",
    "mysql",
    "mariadb",
    "sqlserver",
    "jdbc:sqlserver",
    "jdbc:jtds:sqlserver",
    "oracle",
    "redshift",
    "kafka",
    "hive2",
    "trino",
    "clickhouse",
    "snowflake",
    "databricks",
    "cassandra",
    "HTTPS",
    "",
)
HOSTS = (
    "db.internal",
    "DB.Internal.",
    "10.1.2.3",
    "[2001:DB8::1]",
    "b1.internal,b2.internal",
    "acme-prod.snowflakecomputing.com",
    "dbc-1234.cloud.databricks.com",
    "host\\SQLEXPRESS",
)
PORTS = (None, 5432, "abc")
SUFFIXES = ("", "/app?ssl=true", ";databaseName=app")
HINTS = (None, "postgres", "mssql", "kafka")


def _address(scheme: str, host: str, port: object, suffix: str) -> str:
    authority = host if port is None else f"{host}:{port}"
    prefix = f"{scheme}://" if scheme else ""
    return f"{prefix}{authority}{suffix}"


def build_corpus() -> List[Tuple[str, Optional[str]]]:
    corpus: List[Tuple[str, Optional[str]]] = []
    for scheme, host, port, suffix in itertools.product(
        SCHEMES, HOSTS, PORTS, SUFFIXES
    ):
        raw = _address(scheme, host, port, suffix)
        # A hint matters only to a bare host; cycling them keeps the corpus small.
        hint = HINTS[len(corpus) % len(HINTS)] if not scheme else None
        corpus.append((raw, hint))
    return corpus


if __name__ == "__main__":
    from datahub.ingestion.connection_registry.namespace import normalize_namespace

    # One vector per line keeps the file small and its diffs readable.
    lines = [
        json.dumps(
            {
                "input": raw,
                "platform": hint,
                "expected": normalize_namespace(raw, hint),
            },
            ensure_ascii=True,
        )
        for raw, hint in build_corpus()
    ]
    print("[\n" + ",\n".join(lines) + "\n]")
