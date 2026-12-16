from typing import FrozenSet

LIST_PAGE_SIZE = 5000
# ADLS Gen2 reports each directory as an empty blob carrying this metadata flag.
HNS_FOLDER_METADATA_KEY = "hdi_isfolder"
ACCESS_DENIED_STATUSES: FrozenSet[int] = frozenset({401, 403})
