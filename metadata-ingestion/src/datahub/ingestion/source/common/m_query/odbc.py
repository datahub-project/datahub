import re
from typing import Optional, Tuple, Union

# Platforms reachable only over ODBC, so they have no SupportedDataPlatform member.
# Each value is the platform name its standalone DataHub source registers.
DB2_PLATFORM = "db2"
INFORMIX_PLATFORM = "informix"
TERADATA_PLATFORM = "teradata"
# The ODBC-only platforms whose navigation URN shape OdbcLineage builds to match
# their own DataHub source. Only these follow the Odbc dataset_type_mapping
# entry; other ODBC-only platforms (Sybase, Elasticsearch, Excel, ...) keep
# their lineage filtered out, since their URNs would not join.
ODBC_ONLY_MODELED_PLATFORMS = frozenset(
    {DB2_PLATFORM, INFORMIX_PLATFORM, TERADATA_PLATFORM}
)

server_patterns = [
    r"Server=([^:]+)[:][0-9]+/.*",
    r"SERVER=\{([^}]*)\}",
    r"SERVER=([^;]*)",
    r"HOST=\{([^}]*)\}",
    r"HOST=([^;]*)",
    r"DATA SOURCE=\{([^}]*)\}",
    r"DATA SOURCE=([^;]*)",
    r"DSN=\{([^}]*)\}",
    r"DSN=([^;]*)",
    r"Server=([^;]*)",
    r"S3OutputLocation=([^;]*)",
    r"HTTPPath=([^;]*)",
    r"Host=([^;]*)",
]

# A braced value (dsn={My DSN}) is returned without its braces, as
# server_patterns does, so the DSN keys every dsn_* mapping and the
# server_to_platform_instance lookup with one spelling.
dsn_patterns = [
    r"DSN\s*=\s*\{([^}]*)\}",
    r"DSN\s*=\s*\"([^\"]+)\"",
    r"DSN\s*=\s*\'([^\']+)\'",
    r"DSN\s*=\s*([^;]+)",
]

platform_patterns = {
    "mysql": r"mysql",
    "postgres": r"post(gre(s|sql)?|gres)",
    "mssql": r"(sql\s*server|mssql|sqlncli)",
    "oracle": r"oracle",
    DB2_PLATFORM: r"db2",
    "sqlite": r"sqlite",
    "access": r"(access|\.mdb|\.accdb)",
    "excel": r"(excel|\.xls)",
    "firebird": r"firebird",
    INFORMIX_PLATFORM: r"informix",
    "sybase": r"sybase",
    TERADATA_PLATFORM: r"teradata",
    "hive": r"hive",
    "hadoop": r"hadoop",
    "snowflake": r"snowflake",
    "redshift": r"redshift",
    "bigquery": r"bigquery",
    "athena": r"(athena|aws\s*athena)",
    "databricks": r"(databricks|spark)",
    "elasticsearch": r"elasticsearch",
}

powerbi_platform_names = {
    "mysql": "MySQL",
    "postgres": "PostgreSQL",
    "mssql": "SQL Server",
    "oracle": "Oracle",
    DB2_PLATFORM: "IBM DB2",
    "sqlite": "SQLite",
    "access": "Microsoft Access",
    "excel": "Microsoft Excel",
    "firebird": "Firebird",
    INFORMIX_PLATFORM: "IBM Informix",
    "sybase": "SAP Sybase",
    TERADATA_PLATFORM: "Teradata",
    "hive": "Hive",
    "hadoop": "Hadoop",
    "snowflake": "Snowflake",
    "redshift": "Amazon Redshift",
    "bigquery": "Google BigQuery",
    "athena": "Amazon Athena",
    "databricks": "Databricks",
    "elasticsearch": "Elasticsearch",
}


def normalize_dsn_key(dsn: str) -> str:
    """Normalize a DSN name for comparison: drop one surrounding pair of braces,
    then case-fold.

    extract_dsn returned dsn={My DSN} with its braces before, so recipes may key
    "{My DSN}"; ODBC forbids braces in DSN names, so stripping them loses nothing.
    Uses lower(), not casefold(): for a DSN-only connect string the DSN is also the
    server_to_platform_instance key, whose resolver folds with lower(), so every
    DSN lookup must fold the same way or one DSN could match its dsn_* entries but
    miss its platform_instance."""
    if len(dsn) >= 2 and dsn.startswith("{") and dsn.endswith("}"):
        dsn = dsn[1:-1]
    return dsn.lower()


def extract_driver(connection_string: str) -> Union[str, None]:
    """
    Parse an ODBC connection string and extract the driver name.
    Handles whitespace in driver names and various connection string formats.

    Args:
        connection_string (str): The ODBC connection string

    Returns:
        str: The extracted driver name, or None if not found
    """
    # Match DRIVER={driver name} pattern
    driver_match = re.search(r"DRIVER=\{([^}]*)}", connection_string, re.IGNORECASE)

    if driver_match:
        return driver_match.group(1).strip()

    # Alternative pattern for DRIVER=driver
    driver_match = re.search(r"DRIVER=([^;]*)", connection_string, re.IGNORECASE)

    if driver_match:
        return driver_match.group(1).strip()

    return None


def extract_dsn(connection_string: str) -> Union[str, None]:
    """
    Extract the DSN value from an ODBC connection string.

    Args:
        connection_string (str): The ODBC connection string

    Returns:
        str or None: The extracted DSN value, or None if not found
    """
    for pattern in dsn_patterns:
        match = re.search(pattern, connection_string, re.IGNORECASE)
        if match:
            return match.group(1).strip()

    return None


database_patterns = [
    r"(?:^|;)\s*(?:DATABASE|INITIAL CATALOG)\s*=\s*\{([^}]*)\}",
    r"(?:^|;)\s*(?:DATABASE|INITIAL CATALOG)\s*=\s*([^;]*)",
]


def extract_database(connection_string: str) -> Optional[str]:
    """The database a connect string opens (``Database=`` or ``Initial
    Catalog=``), or None when it names none."""
    for pattern in database_patterns:
        match = re.search(pattern, connection_string, re.IGNORECASE)
        if match and match.group(1).strip():
            return match.group(1).strip()
    return None


def extract_server(connection_string: str) -> Union[str, None]:
    """
    Parse an ODBC connection string and extract the server name.
    Handles various parameter names for server (SERVER, Host, Data Source, etc.)

    Args:
        connection_string (str): The ODBC connection string

    Returns:
        str: The extracted server name, or None if not found
    """
    for pattern in server_patterns:
        server_match = re.search(pattern, connection_string, re.IGNORECASE)
        if server_match:
            return server_match.group(1).strip()

    # Special case for Athena: extract from AwsRegion if no server found
    region_match = re.search(r"AwsRegion=([^;]*)", connection_string, re.IGNORECASE)
    if region_match:
        return f"aws-athena-{region_match.group(1).strip()}"

    # Special case for Databricks: try to extract hostname from JDBC URL
    jdbc_match = re.search(r"jdbc:spark://([^:;/]+)", connection_string, re.IGNORECASE)
    if jdbc_match:
        return jdbc_match.group(1).strip()

    return None


def extract_platform(connection_string: str) -> Tuple[Optional[str], Optional[str]]:
    """
    Extract the database platform name from the ODBC driver name.
    Returns the lowercase platform name.

    Args:
        connection_string (str): The ODBC connection string

    Returns:
        tuple: A tuple containing the normalized platform name and the corresponding
        Power BI platform name, or None if not recognized.
    """
    driver_name = extract_driver(connection_string)
    if not driver_name:
        return None, None

    driver_lower = driver_name.lower()

    for platform, pattern in platform_patterns.items():
        if re.search(pattern, driver_lower):
            return platform, powerbi_platform_names.get(platform)

    return None, None


def normalize_platform_name(platform: str) -> Tuple[Optional[str], Optional[str]]:
    """
    Normalizes the platform name by matching it with predefined patterns and maps it to
    a corresponding Power BI platform name.

    Args:
        platform (str): The platform name to normalize

    Returns:
        tuple: A tuple containing the normalized platform name and the corresponding
        Power BI platform name, or None if not recognized.
    """
    platform_lower = platform.lower()

    for platform, pattern in platform_patterns.items():
        if re.search(pattern, platform_lower):
            return platform, powerbi_platform_names.get(platform)

    return None, None
