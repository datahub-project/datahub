from datahub.ingestion.source.common.m_query import mquery_bridge as _shared_module
from datahub.ingestion.source.powerbi.m_query._deprecated import alias_to_shared_engine

alias_to_shared_engine(__name__, _shared_module)
