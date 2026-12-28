import logging
from typing import Any, Dict

from datahub.utilities.str_enum import StrEnum

logger = logging.getLogger(__name__)


class DatasetSubTypes(StrEnum):
    # Generic SubTypes
    TABLE = "Table"
    VIEW = "View"
    TOPIC = "Topic"
    SCHEMA = "Schema"
    GRAPH = "Graph"
    # System-Specific SubTypes
    LOOKER_EXPLORE = "Explore"
    ELASTIC_INDEX_TEMPLATE = "Index Template"
    ELASTIC_INDEX = "Index"
    ELASTIC_DATASTREAM = "Datastream"
    SALESFORCE_CUSTOM_OBJECT = "Custom Object"
    SALESFORCE_STANDARD_OBJECT = "Object"
    HUBSPOT_OBJECT = "CRM Object"
    HUBSPOT_CUSTOM_OBJECT = "Custom CRM Object"
    HUBSPOT_SEGMENT = "Segment"
    HUBSPOT_FORM = "Form"
    HUBSPOT_HUBDB_TABLE = "HubDB Table"
    QLIK_DATASET = "Qlik Dataset"
    QLIK_TABLE = "Qlik Table"
    QLIK_QVD = "QVD"
    QLIK_APP_FILE = "Qlik App File"
    GRAFANA_DATASET = "Grafana Dataset"
    QUICKSIGHT_DATASET = "Dataset"
    BIGQUERY_TABLE_SNAPSHOT = "Bigquery Table Snapshot"
    SHARDED_TABLE = "Sharded Table"
    EXTERNAL_TABLE = "External Table"
    SIGMA_DATASET = "Sigma Dataset"
    METABASE_MODEL = "Metabase Model"
    SIGMA_DATA_MODEL_ELEMENT = "Sigma Data Model Element"
    MICROSTRATEGY_DATASET = "MicroStrategy Dataset"
    SAC_MODEL = "Model"
    SAC_IMPORT_DATA_MODEL = "Import Data Model"
    SAC_LIVE_DATA_MODEL = "Live Data Model"
    NEO4J_NODE = "Neo4j Node"
    NEO4J_RELATIONSHIP = "Neo4j Relationship"
    SNOWFLAKE_STREAM = "Snowflake Stream"
    KINESIS_STREAM = "Stream"
    SQS_QUEUE = "Queue"
    EVENTBRIDGE_EVENT_BUS = "Event Bus"
    SEMANTIC_VIEW = "Semantic View"
    DYNAMIC_TABLE = "Dynamic Table"
    INTERACTIVE_TABLE = "Interactive Table"
    API_ENDPOINT = "API Endpoint"
    SLACK_CHANNEL = "Slack Channel"
    PROJECTIONS = "Projections"
    TIMESCALEDB_HYPERTABLE = "Hypertable"
    TIMESCALEDB_CONTINUOUS_AGGREGATE = "Continuous Aggregate"
    GOOGLE_SHEETS = "Google Sheets"
    GOOGLE_SHEETS_NAMED_RANGE = "Google Sheets Named Range"
    HIGHTOUCH_MODEL = "Hightouch Model"
    HIGHTOUCH_EVENT_CONTRACT = "Event Contract"
    HIGHTOUCH_EVENT_SOURCE = "Event Source"
    CONNECTION = "Connection"
    SEMANTIC_MODEL = "Semantic Model"
    SEMANTIC_MODEL_DATASET = "Semantic Model Dataset"
    # A load-enabled query of a Power BI Dataflow Gen2; the dataflow itself is
    # a container with BIContainerSubTypes.POWERBI_DATAFLOW.
    POWERBI_DATAFLOW_ENTITY = "Dataflow Entity"
    SNOWFLAKE_STAGE_DATA = "Snowflake Stage Data"
    SAP_HANA_CALCULATION_VIEW = "Calculation View"
    SAP_ANALYTICAL_MODEL = "Analytic Model"
    SAP_LOCAL_TABLE = "Local Table"
    SAP_REMOTE_TABLE = "Remote Table"
    THOUGHTSPOT_WORKSHEET = "Worksheet"
    METRIC_VIEW = "Metric View"
    CUBE = "Cube"
    # Analysis Services table populated by a DAX expression, not an upstream load.
    CALCULATED_TABLE = "Calculated Table"
    # Langfuse
    LANGFUSE_PROMPT = "Langfuse Prompt"

    # TODO: Create separate entity...
    NOTEBOOK = "Notebook"


class GenericContainerSubTypes(StrEnum):
    """Generic container subtypes that are not specific to datasets, BI, flows, or jobs."""

    # Microsoft Fabric
    FABRIC_WORKSPACE = "Fabric Workspace"
    # AWS region containers (kinesis, sqs, sns, lambda, eventbridge, eventbridge-pipes).
    AWS_REGION = "Region"
    HIGHTOUCH_WORKSPACE = "Workspace"
    HUBSPOT_ACCOUNT = "Account"
    HUBSPOT_FOLDER = "Folder"


class DatasetContainerSubTypes(StrEnum):
    # Generic SubTypes
    INSTANCE = "Instance"
    SERVICE = "Service"
    DATABASE = "Database"
    SCHEMA = "Schema"
    # System-Specific SubTypes
    CATALOG = "Catalog"  # Presto or Unity Catalog
    BIGQUERY_PROJECT = "Project"
    BIGQUERY_DATASET = "Dataset"
    # A BigQuery Sharing linked dataset: a read-only pointer into another project.
    BIGQUERY_LINKED_DATASET = "Linked Dataset"
    DATABRICKS_METASTORE = "Metastore"
    DATABRICKS_VOLUME = "Volume"
    FOLDER = "Folder"
    S3_BUCKET = "S3 bucket"
    AWS_ACCOUNT = "AWS Account"
    GCS_BUCKET = "GCS bucket"
    ABS_CONTAINER = "ABS container"
    KEYSPACE = "Keyspace"  # Cassandra
    NAMESPACE = "Namespace"  # Iceberg
    # Dremio
    DREMIO_SPACE = "Dremio Space"
    DREMIO_SOURCE = "Dremio Source"
    DREMIO_FOLDER = "Dremio Folder"
    # SAP Datasphere — value matches the freeform string previously emitted by the
    # connector so existing golden files do not churn.
    SAP_DATASPHERE_SPACE = "Space"
    # Matillion
    MATILLION_PROJECT = "Project"
    MATILLION_ENVIRONMENT = "Environment"
    MATILLION_FOLDER = "Folder"
    # Microsoft Fabric
    FABRIC_LAKEHOUSE = "Fabric Lakehouse"
    FABRIC_WAREHOUSE = "Fabric Warehouse"
    FABRIC_SCHEMA = "Fabric Schema"
    SNOWFLAKE_STAGE = "Snowflake Stage"
    # Pinecone
    PINECONE_INDEX = "Pinecone Index"
    PINECONE_NAMESPACE = "Pinecone Namespace"
    # Cube
    CUBE_DEPLOYMENT = "Cube Deployment"
    # Azure Analysis Services
    ANALYSIS_SERVICES_SERVER = "Analysis Services Server"


class BIContainerSubTypes(StrEnum):
    LOOKER_FOLDER = "Folder"
    LOOKML_PROJECT = "LookML Project"
    LOOKML_MODEL = "LookML Model"
    TABLEAU_SITE = "Site"
    TABLEAU_PROJECT = "Project"
    TABLEAU_WORKBOOK = "Workbook"
    # A BI platform's container of dashboards, such as a Qlik app's sheets.
    WORKBOOK = "Workbook"
    POWERBI_WORKSPACE = "Workspace"
    POWERBI_DATASET = "Semantic Model"
    POWERBI_DATASET_TABLE = "Table"
    POWERBI_DATAFLOW = "Dataflow"
    QLIK_SPACE = "Qlik Space"
    QLIK_APP = "Qlik App"
    SIGMA_WORKSPACE = "Sigma Workspace"
    SIGMA_WORKBOOK = "Sigma Workbook"
    METABASE_COLLECTION = "Metabase Collection"
    SIGMA_DATA_MODEL = "Sigma Data Model"
    MODE_COLLECTION = "Collection"
    GRAFANA_FOLDER = "Folder"
    GRAFANA_DASHBOARD = "Dashboard"
    THOUGHTSPOT_WORKSPACE = "Workspace"
    MICROSTRATEGY_PROJECT = "Project"
    MICROSTRATEGY_FOLDER = "Folder"


class FlowContainerSubTypes(StrEnum):
    GLUE_JOB = "Job"
    MSSQL_JOB = "Job"
    PROCEDURE_CONTAINER = "Procedures Container"
    TIMESCALEDB_BACKGROUND_JOBS = "Background Jobs"
    ADF_DATA_FACTORY = "Data Factory"
    MATILLION_PIPELINE = "Pipeline"
    SNOWFLAKE_TASK_GROUP = "Snowflake Task Group"
    SNOWFLAKE_PIPE_GROUP = "Snowflake Pipe Group"


class JobContainerSubTypes(StrEnum):
    NIFI_PROCESS_GROUP = "Process Group"
    MSSQL_JOBSTEP = "Job Step"
    STORED_PROCEDURE = "Stored Procedure"
    TIMESCALEDB_BACKGROUND_JOB = "Background Job"
    MATILLION_COMPONENT = "Component"
    FUNCTION = "Function"


class BIAssetSubTypes(StrEnum):
    DASHBOARD = "Dashboard"
    CHART = "Chart"

    # Generic SubTypes
    REPORT = "Report"

    # Looker
    LOOKER_LOOK = "Look"

    # ThoughtSpot
    THOUGHTSPOT_ANSWER = "Answer"
    THOUGHTSPOT_LIVEBOARD = "Liveboard"
    THOUGHTSPOT_VISUALIZATION = "Visualization"
    MICROSTRATEGY_DOSSIER = "Dossier"
    MICROSTRATEGY_DOCUMENT = "Document"
    MICROSTRATEGY_VISUALIZATION = "Visualization"

    # PowerBI
    POWERBI_TILE = "PowerBI Tile"
    POWERBI_PAGE = "PowerBI Page"
    POWERBI_VISUAL = "PowerBI Visual"
    POWERBI_APP = "App"
    # Qlik Sense, in Qlik's own terms: an app as a lineage node (its container
    # is the "Qlik App"), and a sheet of an app.
    QLIK_APP_DASHBOARD = "App"
    QLIK_SHEET = "Sheet"
    POWERBI_PAGINATED_REPORT = "PaginatedReport"

    # Mode
    MODE_REPORT = "Report"
    MODE_DATASET = "Dataset"
    MODE_QUERY = "Query"
    MODE_CHART = "Chart"

    # SAP Analytics Cloud
    SAC_STORY = "Story"
    SAC_APPLICATION = "Application"

    # Hex
    HEX_PROJECT = "Project"
    HEX_COMPONENT = "Component"

    # Streamlit
    STREAMLIT = "Streamlit"


class MLAssetSubTypes(StrEnum):
    MLFLOW_TRAINING_RUN = "ML Training Run"
    MLFLOW_EXPERIMENT = "ML Experiment"
    VERTEX_EXPERIMENT = "Experiment"
    VERTEX_EXPERIMENT_RUN = "Experiment Run"
    VERTEX_EXECUTION = "Execution"

    VERTEX_MODEL = "ML Model"
    VERTEX_MODEL_GROUP = "ML Model Group"
    VERTEX_MODEL_EVALUATION = "Model Evaluation"
    VERTEX_TRAINING_JOB = "Training Job"
    VERTEX_ENDPOINT = "Endpoint"
    VERTEX_DATASET = "Dataset"
    VERTEX_PROJECT = "Project"
    VERTEX_PIPELINE = "Pipeline"
    VERTEX_PIPELINE_RUN = "Pipeline Run"
    VERTEX_PIPELINE_TASK = "Task"
    VERTEX_PIPELINE_TASK_RUN = "Task Run"

    FOLDER = "Folder"

    # Langfuse
    LANGFUSE_PROJECT = "Langfuse Project"
    LANGFUSE_TRACE = "Langfuse Trace"
    LANGFUSE_GENERATION = "Langfuse Generation"


class DocumentSubTypes(StrEnum):
    # Documents that stand for a folder in the source system, matching the value
    # DataHub uses for natively-created folders.
    FOLDER = "Folder"


class DataFlowSubTypes(StrEnum):
    # dlt
    DLT_PIPELINE = "dlt Pipeline"
    # SAP Datasphere: each flow is its own DataFlow with one DataJob per target.
    SAP_DATA_FLOW = "Data Flow"
    SAP_REPLICATION_FLOW = "Replication Flow"
    SAP_TRANSFORMATION_FLOW = "Transformation Flow"
    SAP_TASK_CHAIN = "Task Chain"
    # Amazon Data Firehose — each Firehose stream is its own pipeline (DataFlow).
    KINESIS_FIREHOSE_STREAM = "Firehose Stream"
    # AWS Lambda / EventBridge resources wired to SQS or SNS: one DataFlow each.
    LAMBDA_FUNCTION = "Lambda Function"
    EVENTBRIDGE_RULE = "EventBridge Rule"
    EVENTBRIDGE_PIPE = "EventBridge Pipe"
    HUBSPOT_WORKFLOW = "Workflow"


class DataJobSubTypes(StrEnum):
    # SAP Datasphere flow tasks (one task per target within a flow).
    SAP_DATA_FLOW_TASK = "Data Flow Task"
    SAP_REPLICATION_TASK = "Replication Task"
    SAP_TRANSFORMATION_TASK = "Transformation Task"
    SAP_TASK_CHAIN_STEP = "Task Chain Step"
    # Amazon Data Firehose — the single delivery step within a Firehose stream.
    KINESIS_FIREHOSE_DELIVERY = "Delivery"
    # The single step inside each Lambda / EventBridge DataFlow above.
    LAMBDA_INVOCATION = "Lambda Invocation"
    EVENTBRIDGE_ROUTE = "Route"
    EVENTBRIDGE_PIPE_STEP = "Pipe"
    # HubSpot workflows: one job for the enrollment trigger, one per action.
    HUBSPOT_WORKFLOW_TRIGGER = "Enrollment Trigger"
    HUBSPOT_WORKFLOW_ACTION = "Workflow Action"
    # ADF Activity Types
    ADF_COPY_ACTIVITY = "Copy Activity"
    ADF_DATA_FLOW_ACTIVITY = "Data Flow Activity"
    ADF_EXECUTE_PIPELINE = "Execute Pipeline"
    ADF_LOOKUP_ACTIVITY = "Lookup Activity"
    ADF_GET_METADATA_ACTIVITY = "Get Metadata Activity"
    ADF_STORED_PROCEDURE_ACTIVITY = "Stored Procedure Activity"
    ADF_SCRIPT_ACTIVITY = "Script Activity"
    ADF_WEB_ACTIVITY = "Web Activity"
    ADF_WEBHOOK_ACTIVITY = "Webhook Activity"
    ADF_IF_CONDITION = "If Condition"
    ADF_FOREACH_LOOP = "ForEach Loop"
    ADF_UNTIL_LOOP = "Until Loop"
    ADF_WAIT_ACTIVITY = "Wait Activity"
    ADF_SET_VARIABLE = "Set Variable"
    ADF_APPEND_VARIABLE = "Append Variable"
    ADF_SWITCH_ACTIVITY = "Switch Activity"
    ADF_FILTER_ACTIVITY = "Filter Activity"
    ADF_VALIDATION_ACTIVITY = "Validation Activity"
    ADF_DATABRICKS_NOTEBOOK = "Databricks Notebook"
    ADF_DATABRICKS_SPARK_JAR = "Databricks Spark Jar"
    ADF_DATABRICKS_SPARK_PYTHON = "Databricks Spark Python"
    ADF_HDINSIGHT_HIVE = "HDInsight Hive"
    ADF_HDINSIGHT_PIG = "HDInsight Pig"
    ADF_HDINSIGHT_SPARK = "HDInsight Spark"
    ADF_HDINSIGHT_MAPREDUCE = "HDInsight MapReduce"
    ADF_HDINSIGHT_STREAMING = "HDInsight Streaming"
    ADF_AZURE_FUNCTION_ACTIVITY = "Azure Function Activity"
    ADF_AZURE_ML_BATCH = "Azure ML Batch"
    ADF_AZURE_ML_UPDATE = "Azure ML Update"
    ADF_AZURE_ML_PIPELINE = "Azure ML Pipeline"
    ADF_CUSTOM_ACTIVITY = "Custom Activity"
    ADF_DELETE_ACTIVITY = "Delete Activity"
    ADF_SYNAPSE_NOTEBOOK = "Synapse Notebook"
    ADF_SPARK_JOB = "Spark Job"
    ADF_SYNAPSE_SPARK_JOB = "Synapse Spark Job"
    ADF_SQL_POOL_STORED_PROCEDURE = "SQL Pool Stored Procedure"
    ADF_FAIL_ACTIVITY = "Fail Activity"

    # Hightouch
    HIGHTOUCH_SYNC = "Sync"

    # Fabric Data Factory Activity Types (Fabric-specific, not in ADF)
    FABRIC_SPARK_JOB_DEFINITION = "Spark Job Definition"
    FABRIC_INVOKE_COPY_JOB = "Invoke Copy Job"
    FABRIC_EXECUTE_SSIS_PACKAGE = "Execute SSIS Package"
    FABRIC_KQL_ACTIVITY = "KQL Activity"
    FABRIC_TRIDENT_NOTEBOOK = "Trident Notebook"
    FABRIC_OFFICE365_EMAIL = "Office 365 Email"
    FABRIC_EMAIL_ACTIVITY = "Email Activity"
    FABRIC_TEAMS_ACTIVITY = "Teams Activity"
    FABRIC_PBI_SEMANTIC_MODEL_REFRESH = "PBI Semantic Model Refresh"
    FABRIC_REFRESH_DATAFLOW = "Refresh Data Flow"
    FABRIC_HDINSIGHT_ACTIVITY = "HDInsight Activity"
    FABRIC_DATA_LAKE_ANALYTICS = "Data Lake Analytics"
    FABRIC_AZURE_ML_EXECUTE_PIPELINE = "Azure ML Execute Pipeline"

    # Snowflake
    SNOWFLAKE_TASK = "Snowflake Task"
    SNOWFLAKE_PIPE = "Snowflake Pipe"

    # dlt
    DLT_RESOURCE = "dlt Resource"


def create_source_capability_modifier_enum():
    all_values: Dict[str, Any] = {}
    source_enums = [
        DatasetSubTypes,
        GenericContainerSubTypes,
        DatasetContainerSubTypes,
        BIContainerSubTypes,
        FlowContainerSubTypes,
        JobContainerSubTypes,
        BIAssetSubTypes,
        MLAssetSubTypes,
        DataFlowSubTypes,
        DataJobSubTypes,
    ]

    for enum_class in source_enums:
        for member in enum_class:  # type: ignore[var-annotated]
            if member.name in all_values:
                logger.debug(
                    f"Warning: {member.name} already exists with value {all_values[member.name]}, skipping {member.value}"
                )
                continue
            all_values[member.name] = member.value

    enum_code = "class SourceCapabilityModifier(StrEnum):\n"
    for name, value in all_values.items():
        enum_code += f'    {name} = "{value}"\n'

    exec(enum_code, globals())
    return globals()["SourceCapabilityModifier"]


# This will have all values from the enums above
SourceCapabilityModifier = create_source_capability_modifier_enum()
