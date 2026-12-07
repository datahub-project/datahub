"""Fabric-wide constants shared across all Fabric ingestion sources."""

import re
from typing import Dict

# Fabric web UI base URL for building external links
FABRIC_APP_BASE_URL = "https://app.fabric.microsoft.com"

# Source: https://learn.microsoft.com/en-us/rest/api/fabric/core/connections/list-supported-connection-types?tabs=HTTP
# Unmapped connection types fall back to using the connection type string
# itself as the platform name (e.g. "SapHana" → platform "SapHana").
FABRIC_CONNECTION_PLATFORM_MAP: Dict[str, str] = {
    # --- Fabric OneLake (data-bearing items ingested by the OneLake connector) ---
    "Lakehouse": "fabric-onelake",
    "Warehouse": "fabric-onelake",
    "FabricSql": "fabric-onelake",
    "DataLake": "fabric-onelake",
    "SqlAnalyticsEndpoint": "fabric-onelake",
    "FabricSqlEndpointMetadata": "fabric-onelake",
    # --- Fabric non-data items ---
    "CopyJob": "fabric-data-factory",
    "FabricDataPipelines": "fabric-data-factory",
    "FabricMaps": "fabric",
    "FabricMaterializedLakeView": "fabric",
    "SparkJobDefinition": "fabric",
    "UserDataFunctions": "fabric",
    "Notebook": "fabric",
    # Power BI / Power Platform
    "PowerBI": "powerbi",
    "PowerBIDatasets": "powerbi",
    "PowerBIDatamarts": "powerbi",
    "PowerPlatformDataflows": "powerbi",
    "AutoPremium": "powerbi",
    "CapacityMetricsCES": "powerbi",
    "MetricsDataConnector": "powerbi",
    "UsageMetricsDataConnector": "powerbi",
    "UsageMetricsCES": "powerbi",
    # --- SQL Server / Azure SQL ---
    "SQL": "mssql",
    "AzureSqlMI": "mssql",
    "AmazonRdsForSqlServer": "mssql",
    "Synapse": "mssql",
    "AzureSynapseWorkspace": "mssql",
    # --- MySQL ---
    "MySql": "mysql",
    "AzureDatabaseForMySQL": "mysql",
    "MariaDBForPipeline": "mysql",
    # --- Oracle ---
    "Oracle": "oracle",
    "AmazonRdsForOracle": "oracle",
    # --- PostgreSQL ---
    "PostgreSQL": "postgres",
    "AzurePostgreSQL": "postgres",
    # --- Azure Blob / Data Lake Storage ---
    "AzureBlobs": "abs",
    "AzureDataLakeStorage": "abs",
    "AdlsGen2CosmosStructuredStream": "abs",
    "AzureDataLakeStoreCosmosStructuredStream": "abs",
    # --- Google BigQuery ---
    "GoogleBigQuery": "bigquery",
    "GoogleBigQueryAad": "bigquery",
    # --- Amazon Redshift ---
    "AmazonRedshift": "redshift",
    # --- Snowflake ---
    "Snowflake": "snowflake",
    # --- Hive ---
    "ApacheHive": "hive",
    "AzureHive": "hive",
    # --- Spark ---
    "Spark": "spark",
    # --- Databricks ---
    "Databricks": "databricks",
    "DatabricksMultiCloud": "databricks",
    "AzureDatabricksWorkspace": "databricks",
    # --- Dremio ---
    "Dremio": "dremio",
    "DremioCloud": "dremio",
    "DremioIcebergCatalog": "dremio",
    # --- Salesforce ---
    "Salesforce": "salesforce",
    "SalesforceServiceCloud": "salesforce",
    # --- Vertica ---
    "Vertica": "vertica",
    # --- Azure Data Explorer (Kusto) ---
    "AzureDataExplorer": "kusto",
    # --- Apache Cassandra ---
    "Cassandra": "cassandra",
    # --- Kafka ---
    "ConfluentCloud": "kafka",
    # --- Google Cloud Storage ---
    "GoogleCloudStorage": "gcs",
    "SAPDatasphereGoogleCloudStorage": "gcs",
    # --- HDFS ---
    "HdfsForPipeline": "hdfs",
    # --- Amazon S3 ---
    "AmazonS3": "s3",
    "AmazonS3Compatible": "s3",
    "SAPDatasphereAmazonS3": "s3",
    # --- MongoDB ---
    "MongoDBAtlasForPipeline": "mongodb",
    "MongoDBForPipeline": "mongodb",
    # --- Presto ---
    "Presto": "presto",
    # --- dbt ---
    "DataBuildToolJob": "dbt",
    # --- Elasticsearch ---
    "ElasticSearch": "elasticsearch",
    # --- Looker ---
    "Looker": "looker",
    # --- Delta Lake / Delta Sharing ---
    "DeltaSharing": "delta-lake",
    # --- Microsoft Dataverse (Dynamics 365) ---
    "CommonDataService": "dataverse",
    "CommonDataServiceForApps": "dataverse",
    "Dataverse": "dataverse",
    "Dynamics": "dataverse",
    "DynamicsCrm": "dataverse",
}

# Fallback when a Copy activity's connection is not in the connections cache
# (e.g. the service principal cannot read it). The dataset type is always
# present in pipeline-content.json, keyed by datasetSettings.type.
FABRIC_DATASET_TYPE_PLATFORM_MAP: Dict[str, str] = {
    "CommonDataServiceForAppsEntity": "dataverse",
    "DynamicsEntity": "dataverse",
    "DynamicsCrmEntity": "dataverse",
    "SnowflakeTable": "snowflake",
    "SqlServerTable": "mssql",
    "AzureSqlTable": "mssql",
    "AzureSqlMITable": "mssql",
    "AzurePostgreSqlTable": "postgres",
    "PostgreSqlTable": "postgres",
    "PostgreSqlV2Table": "postgres",
    "AmazonRedshiftTable": "redshift",
    "LakehouseTable": "fabric-onelake",
    "DataWarehouseTable": "fabric-onelake",
}

# Platforms whose DataHub connectors name tables database.schema.table. For
# these, a Copy dataset's "database" property is part of the dataset name.
FABRIC_THREE_PART_NAME_PLATFORMS = frozenset(
    {"snowflake", "mssql", "postgres", "redshift"}
)

# String interpolation in pipeline dynamic content, e.g. "tbl_@{item().Name}".
# "@@{" escapes a literal "@{", so an "@{" preceded by "@" is not an expression.
FABRIC_INTERPOLATION_PATTERN = re.compile(r"(?<!@)@\{")

# Platforms whose DataHub connectors lowercase URNs by default. Copy lineage
# lowercases their names unless convert_urns_to_lowercase says otherwise.
FABRIC_LOWERCASE_BY_DEFAULT_PLATFORMS = frozenset({"snowflake"})
