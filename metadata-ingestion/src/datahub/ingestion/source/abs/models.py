from datetime import datetime

from pydantic import BaseModel


class ListedFile(BaseModel):
    path: str
    name: str
    last_modified: datetime
    size: int
