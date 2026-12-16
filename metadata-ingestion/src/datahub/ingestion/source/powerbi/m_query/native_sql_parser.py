import typing as _typing

from datahub.ingestion.source.common.m_query import native_sql_parser as _shared_module
from datahub.ingestion.source.powerbi.m_query._deprecated import alias_to_shared_engine

if _typing.TYPE_CHECKING:
    # Gives type checkers the moved module's names under the old path.
    from datahub.ingestion.source.common.m_query.native_sql_parser import *  # noqa: F403

alias_to_shared_engine(__name__, _shared_module)
