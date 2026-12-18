from dataclasses import dataclass
from datetime import datetime


# A dataclass, not a pydantic model: one is made per listed blob, and the values come
# straight from the SDK, so validation would only add cost.
@dataclass(frozen=True)
class ListedFile:
    path: str
    name: str
    last_modified: datetime
    size: int
