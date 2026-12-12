from typing import FrozenSet

# StorageBlobLogs operations that write a file's content, through the Blob and
# Data Lake (ADLS Gen2) APIs.
WRITE_OPERATIONS: FrozenSet[str] = frozenset(
    {
        "PutBlob",
        "PutBlockList",
        "PutBlobFromURL",
        "CopyBlob",
        "CopyBlobFromURL",
        "AppendBlock",
        "PutPage",
        "CreatePathFile",
        "AppendFile",
        "FlushFile",
        "RenamePathFile",
    }
)
# Files looked up per query; keeps each query well under the service's size limit.
LOOKUP_BATCH_SIZE = 100
DEFAULT_LOOKBACK_DAYS = 90
MAX_LOOKBACK_DAYS = 730

# The newest successful write per file. Parameters are spliced in as KQL
# dynamic literals (JSON), never as raw text.
LAST_WRITER_QUERY = """
let account = {account};
let operations = dynamic({operations});
let keys = dynamic({keys});
StorageBlobLogs
| where AccountName == account
| where StatusText == "Success"
| where OperationName in (operations)
| where ObjectKey in (keys)
| summarize arg_max(TimeGenerated, RequesterUpn, RequesterAppId, RequesterObjectId, AuthenticationType) by ObjectKey
"""
