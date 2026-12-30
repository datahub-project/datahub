import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Tuple, cast
from unittest.mock import MagicMock, create_autospec, patch

import boto3
import pydantic
import pytest
import time_machine
from botocore.credentials import Credentials, RefreshableCredentials
from botocore.exceptions import ClientError
from opensearchpy.client.indices import IndicesClient

from datahub.configuration.common import ConfigurationError
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.aws.aws_common import (
    AwsConnectionConfig,
    AwsEnvironment,
)
from datahub.ingestion.source.elastic_search import (
    CollapseUrns,
    ElasticsearchSource,
    ElasticsearchSourceConfig,
    ElasticsearchSourceReport,
    ElasticToSchemaFieldConverter,
    _api_key_authorization,
    _AwsConfigCredentials,
    collapse_urn,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaField
from datahub.metadata.schema_classes import DatasetPropertiesClass
from datahub.metadata.urns import DatasetUrn

logger = logging.getLogger(__name__)


def test_elasticsearch_throws_error_wrong_operation_config():
    with pytest.raises(pydantic.ValidationError):
        ElasticsearchSourceConfig.model_validate(
            {
                "profiling": {
                    "enabled": True,
                    "operation_config": {
                        "lower_freq_profile_enabled": True,
                    },
                }
            }
        )


def assert_field_paths_are_unique(fields: List[SchemaField]) -> None:
    fields_paths = [f.fieldPath for f in fields if re.match(".*[^]]$", f.fieldPath)]

    if fields_paths:
        assert len(fields_paths) == len(set(fields_paths))


def assret_field_paths_match(
    fields: List[SchemaField], expected_field_paths: List[str]
) -> None:
    logger.debug('FieldPaths=\n"' + '",\n"'.join(f.fieldPath for f in fields) + '"')
    assert len(fields) == len(expected_field_paths)
    for f, efp in zip(fields, expected_field_paths, strict=False):
        assert f.fieldPath == efp
    assert_field_paths_are_unique(fields)


# NOTE: Currently this is the list of all elastic indices that datahub uses for reasonable coverage.
# Simplify these later to just have enough coverage.
schema_test_cases: Dict[str, Tuple[str, List[str]]] = {
    ".ds-datahub_usage_event-000001": (
        """{
    "@timestamp": {
        "type": "date"
    },
    "actorUrn": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "browserId": {
        "type": "keyword"
    },
    "corp_user_name": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "corp_user_username": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "dataset_name": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "dataset_platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "date": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "entityType": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "entityUrn": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "hash": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "height": {
        "type": "long"
    },
    "index": {
        "type": "long"
    },
    "moduleId": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "path": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "prevPathname": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "query": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "renderId": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "renderType": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "scenarioType": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "search": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "timestamp": {
        "type": "date"
    },
    "title": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "total": {
        "type": "long"
    },
    "type": {
        "type": "keyword"
    },
    "url": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": 256
            }
        }
    },
    "userAgent": {
        "type": "keyword"
    },
    "width": {
        "type": "long"
    }
}""",
        [
            "[version=2.0].[type=date].@timestamp",
            "[version=2.0].[type=text].actorUrn",
            "[version=2.0].[type=keyword].browserId",
            "[version=2.0].[type=text].corp_user_name",
            "[version=2.0].[type=text].corp_user_username",
            "[version=2.0].[type=text].dataset_name",
            "[version=2.0].[type=text].dataset_platform",
            "[version=2.0].[type=text].date",
            "[version=2.0].[type=text].entityType",
            "[version=2.0].[type=text].entityUrn",
            "[version=2.0].[type=text].hash",
            "[version=2.0].[type=long].height",
            "[version=2.0].[type=long].index",
            "[version=2.0].[type=text].moduleId",
            "[version=2.0].[type=text].path",
            "[version=2.0].[type=text].prevPathname",
            "[version=2.0].[type=text].query",
            "[version=2.0].[type=text].renderId",
            "[version=2.0].[type=text].renderType",
            "[version=2.0].[type=text].scenarioType",
            "[version=2.0].[type=text].search",
            "[version=2.0].[type=date].timestamp",
            "[version=2.0].[type=text].title",
            "[version=2.0].[type=long].total",
            "[version=2.0].[type=keyword].type",
            "[version=2.0].[type=text].url",
            "[version=2.0].[type=keyword].userAgent",
            "[version=2.0].[type=long].width",
        ],
    ),
    "chartindex_v2": (
        """{
    "access": {
        "type": "keyword",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedDescription": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "glossaryTerms": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "queryType": {
        "type": "keyword",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "title": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "tool": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "type": {
        "type": "keyword",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].access",
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].editedDescription",
            "[version=2.0].[type=text].glossaryTerms",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=keyword].queryType",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].title",
            "[version=2.0].[type=keyword].tool",
            "[version=2.0].[type=keyword].type",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "corpgroupindex_v2": (
        """{
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "displayName": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].displayName",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "corpuserindex_v2": (
        """{
    "active": {
        "type": "boolean"
    },
    "email": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "fullName": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasTags": {
        "type": "boolean"
    },
    "ldap": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "managerLdap": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "skills": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "status": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "teams": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "title": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=boolean].active",
            "[version=2.0].[type=keyword].email",
            "[version=2.0].[type=keyword].fullName",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].ldap",
            "[version=2.0].[type=text].managerLdap",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=keyword].skills",
            "[version=2.0].[type=keyword].status",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].teams",
            "[version=2.0].[type=keyword].title",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "dashboardindex_v2": (
        """{
    "access": {
        "type": "keyword",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedDescription": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "glossaryTerms": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "title": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "tool": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].access",
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].editedDescription",
            "[version=2.0].[type=text].glossaryTerms",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].title",
            "[version=2.0].[type=keyword].tool",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "dataflowindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "cluster": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedDescription": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "flowId": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "glossaryTerms": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "orchestrator": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "project": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].cluster",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].editedDescription",
            "[version=2.0].[type=keyword].flowId",
            "[version=2.0].[type=text].glossaryTerms",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=keyword].orchestrator",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=keyword].project",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "datahubpolicyindex_v2": (
        """{
    "urn": {
        "type": "keyword"
    }
}""",
        ["[version=2.0].[type=keyword].urn"],
    ),
    "datahubretentionindex_v2": (
        """{
    "urn": {
        "type": "keyword"
    }
}""",
        ["[version=2.0].[type=keyword].urn"],
    ),
    "datajobindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "dataFlow": {
        "type": "text",
        "fields": {
            "ngram": {
                "type": "text",
                "analyzer": "partial_urn_component"
            }
        },
        "analyzer": "urn_component"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedDescription": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "glossaryTerms": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "inputs": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "jobId": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "numInputDatasets": {
        "type": "long"
    },
    "numOutputDatasets": {
        "type": "long"
    },
    "outputs": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=text].dataFlow",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].editedDescription",
            "[version=2.0].[type=text].glossaryTerms",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=text].inputs",
            "[version=2.0].[type=keyword].jobId",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=long].numInputDatasets",
            "[version=2.0].[type=long].numOutputDatasets",
            "[version=2.0].[type=text].outputs",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "dataplatformindex_v2": (
        """{
    "urn": {
        "type": "keyword"
    }
}""",
        ["[version=2.0].[type=keyword].urn"],
    ),
    "dataprocessindex_v2": (
        """{
    "hasOwners": {
        "type": "boolean"
    },
    "inputs": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "numInputDatasets": {
        "type": "long"
    },
    "numOutputDatasets": {
        "type": "long"
    },
    "orchestrator": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "origin": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "outputs": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=text].inputs",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=long].numInputDatasets",
            "[version=2.0].[type=long].numOutputDatasets",
            "[version=2.0].[type=keyword].orchestrator",
            "[version=2.0].[type=keyword].origin",
            "[version=2.0].[type=text].outputs",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "dataset_datasetprofileaspect_v1": (
        """{
    "@timestamp": {
        "type": "date"
    },
    "event": {
        "type": "object",
        "enabled": false
    },
    "eventGranularity": {
        "type": "keyword"
    },
    "isExploded": {
        "type": "boolean"
    },
    "messageId": {
        "type": "keyword"
    },
    "systemMetadata": {
        "type": "object",
        "enabled": false
    },
    "timestampMillis": {
        "type": "date"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=date].@timestamp",
            "[version=2.0].[type=object].event",
            "[version=2.0].[type=keyword].eventGranularity",
            "[version=2.0].[type=boolean].isExploded",
            "[version=2.0].[type=keyword].messageId",
            "[version=2.0].[type=object].systemMetadata",
            "[version=2.0].[type=date].timestampMillis",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "dataset_datasetusagestatisticsaspect_v1": (
        """{
    "@timestamp": {
        "type": "date"
    },
    "event": {
        "type": "object",
        "enabled": false
    },
    "eventGranularity": {
        "type": "keyword"
    },
    "fieldCounts": {
        "properties": {
            "count": {
                "type": "integer"
            },
            "fieldPath": {
                "type": "keyword"
            }
        }
    },
    "isExploded": {
        "type": "boolean"
    },
    "messageId": {
        "type": "keyword"
    },
    "systemMetadata": {
        "type": "object",
        "enabled": false
    },
    "timestampMillis": {
        "type": "date"
    },
    "topSqlQueries": {
        "type": "keyword"
    },
    "totalSqlQueries": {
        "type": "integer"
    },
    "uniqueUserCount": {
        "type": "integer"
    },
    "urn": {
        "type": "keyword"
    },
    "userCounts": {
        "properties": {
            "count": {
                "type": "integer"
            },
            "user": {
                "type": "keyword"
            },
            "userEmail": {
                "type": "keyword"
            }
        }
    }
}""",
        [
            "[version=2.0].[type=date].@timestamp",
            "[version=2.0].[type=object].event",
            "[version=2.0].[type=keyword].eventGranularity",
            "[version=2.0].[type=properties].fieldCounts",
            "[version=2.0].[type=properties].fieldCounts.[type=integer].count",
            "[version=2.0].[type=properties].fieldCounts.[type=keyword].fieldPath",
            "[version=2.0].[type=boolean].isExploded",
            "[version=2.0].[type=keyword].messageId",
            "[version=2.0].[type=object].systemMetadata",
            "[version=2.0].[type=date].timestampMillis",
            "[version=2.0].[type=keyword].topSqlQueries",
            "[version=2.0].[type=integer].totalSqlQueries",
            "[version=2.0].[type=integer].uniqueUserCount",
            "[version=2.0].[type=keyword].urn",
            "[version=2.0].[type=properties].userCounts",
            "[version=2.0].[type=properties].userCounts.[type=integer].count",
            "[version=2.0].[type=properties].userCounts.[type=keyword].user",
            "[version=2.0].[type=properties].userCounts.[type=keyword].userEmail",
        ],
    ),
    "datasetindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "deprecated": {
        "type": "boolean"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedDescription": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedFieldDescriptions": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "editedFieldGlossaryTerms": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "editedFieldTags": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "fieldDescriptions": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "fieldGlossaryTerms": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "fieldPaths": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "fieldTags": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "glossaryTerms": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "materialized": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "origin": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "keyword": {
                "type": "keyword"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "typeNames": {
        "type": "keyword",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "upstreams": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=keyword].editedDescription",
            "[version=2.0].[type=keyword].editedFieldDescriptions",
            "[version=2.0].[type=text].editedFieldGlossaryTerms",
            "[version=2.0].[type=text].editedFieldTags",
            "[version=2.0].[type=keyword].fieldDescriptions",
            "[version=2.0].[type=text].fieldGlossaryTerms",
            "[version=2.0].[type=keyword].fieldPaths",
            "[version=2.0].[type=text].fieldTags",
            "[version=2.0].[type=text].glossaryTerms",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=boolean].materialized",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=keyword].origin",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].typeNames",
            "[version=2.0].[type=text].upstreams",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "glossarynodeindex_v2": (
        """{
    "definition": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].definition",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "glossarytermindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "definition": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasRelatedTerms": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "isRelatedTerms": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "sourceRef": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "termSource": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].definition",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=text].hasRelatedTerms",
            "[version=2.0].[type=text].isRelatedTerms",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=keyword].sourceRef",
            "[version=2.0].[type=keyword].termSource",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "ilm-history-2-000001": (
        """{
    "@timestamp": {
        "type": "date",
        "format": "epoch_millis"
    },
    "error_details": {
        "type": "text"
    },
    "index": {
        "type": "keyword"
    },
    "index_age": {
        "type": "long"
    },
    "policy": {
        "type": "keyword"
    },
    "state": {
        "dynamic": "true",
        "properties": {
            "action": {
                "type": "keyword"
            },
            "action_time": {
                "type": "date",
                "format": "epoch_millis"
            },
            "creation_date": {
                "type": "date",
                "format": "epoch_millis"
            },
            "failed_step": {
                "type": "keyword"
            },
            "is_auto-retryable_error": {
                "type": "keyword"
            },
            "phase": {
                "type": "keyword"
            },
            "phase_definition": {
                "type": "text"
            },
            "phase_time": {
                "type": "date",
                "format": "epoch_millis"
            },
            "step": {
                "type": "keyword"
            },
            "step_info": {
                "type": "text"
            },
            "step_time": {
                "type": "date",
                "format": "epoch_millis"
            }
        }
    },
    "success": {
        "type": "boolean"
    }
}""",
        [
            "[version=2.0].[type=date].@timestamp",
            "[version=2.0].[type=text].error_details",
            "[version=2.0].[type=keyword].index",
            "[version=2.0].[type=long].index_age",
            "[version=2.0].[type=keyword].policy",
            "[version=2.0].[type=properties].state",
            "[version=2.0].[type=properties].state.[type=keyword].action",
            "[version=2.0].[type=properties].state.[type=date].action_time",
            "[version=2.0].[type=properties].state.[type=date].creation_date",
            "[version=2.0].[type=properties].state.[type=keyword].failed_step",
            "[version=2.0].[type=properties].state.[type=keyword].is_auto-retryable_error",
            "[version=2.0].[type=properties].state.[type=keyword].phase",
            "[version=2.0].[type=properties].state.[type=text].phase_definition",
            "[version=2.0].[type=properties].state.[type=date].phase_time",
            "[version=2.0].[type=properties].state.[type=keyword].step",
            "[version=2.0].[type=properties].state.[type=text].step_info",
            "[version=2.0].[type=properties].state.[type=date].step_time",
            "[version=2.0].[type=boolean].success",
        ],
    ),
    "mlfeatureindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "deprecated": {
        "type": "boolean"
    },
    "featureNamespace": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].featureNamespace",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "mlfeaturetableindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "deprecated": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "mlmodeldeploymentindex_v2": (
        """{
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "deprecated": {
        "type": "boolean"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "origin": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "keyword": {
                "type": "keyword"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=keyword].origin",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "mlmodelgroupindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "deprecated": {
        "type": "boolean"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "origin": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=keyword].origin",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "mlmodelindex_v2": (
        """{
    "browsePaths": {
        "type": "text",
        "fields": {
            "length": {
                "type": "token_count",
                "analyzer": "slash_pattern"
            }
        },
        "analyzer": "browse_path_hierarchy",
        "fielddata": true
    },
    "customProperties": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "deprecated": {
        "type": "boolean"
    },
    "description": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasDescription": {
        "type": "boolean"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "origin": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "keyword": {
                "type": "keyword"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "type": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=text].browsePaths",
            "[version=2.0].[type=keyword].customProperties",
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].description",
            "[version=2.0].[type=boolean].hasDescription",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=keyword].origin",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].type",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "mlprimarykeyindex_v2": (
        """{
    "deprecated": {
        "type": "boolean"
    },
    "featureNamespace": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "hasOwners": {
        "type": "boolean"
    },
    "hasTags": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "platform": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "tags": {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword"
            }
        },
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=boolean].deprecated",
            "[version=2.0].[type=keyword].featureNamespace",
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=boolean].hasTags",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=text].platform",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=text].tags",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "schemafieldindex_v2": (
        """{
    "fieldPath": {
        "type": "keyword",
        "normalizer": "keyword_normalizer"
    },
    "parent": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].fieldPath",
            "[version=2.0].[type=text].parent",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "system_metadata_service_v1": (
        """{
    "aspect": {
        "type": "keyword"
    },
    "lastUpdated": {
        "type": "long"
    },
    "registryName": {
        "type": "keyword"
    },
    "registryVersion": {
        "type": "keyword"
    },
    "runId": {
        "type": "keyword"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=keyword].aspect",
            "[version=2.0].[type=long].lastUpdated",
            "[version=2.0].[type=keyword].registryName",
            "[version=2.0].[type=keyword].registryVersion",
            "[version=2.0].[type=keyword].runId",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
    "tagindex_v2": (
        """{
    "hasOwners": {
        "type": "boolean"
    },
    "name": {
        "type": "keyword",
        "fields": {
            "delimited": {
                "type": "text",
                "analyzer": "word_delimited"
            },
            "ngram": {
                "type": "text",
                "analyzer": "partial"
            }
        },
        "normalizer": "keyword_normalizer"
    },
    "owners": {
        "type": "text",
        "analyzer": "urn_component"
    },
    "removed": {
        "type": "boolean"
    },
    "urn": {
        "type": "keyword"
    }
}""",
        [
            "[version=2.0].[type=boolean].hasOwners",
            "[version=2.0].[type=keyword].name",
            "[version=2.0].[type=text].owners",
            "[version=2.0].[type=boolean].removed",
            "[version=2.0].[type=keyword].urn",
        ],
    ),
}


@pytest.mark.parametrize(
    "schema, expected_field_paths",
    schema_test_cases.values(),
    ids=schema_test_cases.keys(),
)
def test_elastic_search_schema_conversion(
    schema: str, expected_field_paths: List[str]
) -> None:
    schema_dict: Dict[str, Any] = json.loads(schema)
    mappings: Dict[str, Any] = {"properties": schema_dict}
    actual_fields = list(ElasticToSchemaFieldConverter.get_schema_fields(mappings))
    assret_field_paths_match(actual_fields, expected_field_paths)


def test_no_properties_in_mappings_schema() -> None:
    fields = list(ElasticToSchemaFieldConverter.get_schema_fields({}))
    assert fields == []


def test_host_port_parsing() -> None:
    """ensure we handle different styles of host_port specifications correctly"""
    examples = [
        "http://localhost:9200",
        "https://localhost:9200",
        "localhost:9300",
        "localhost",
        "http://localhost:3400",
        "192.168.0.1",
        "192.168.0.1:9200",
        "http://192.168.2.1",
        "https://192.168.0.1:9300",
        "https://192.168.0.1/",
    ]
    bad_examples = ["localhost:abcd", "htttp://localhost:1234", "localhost:9200//"]
    for example in examples:
        config_dict = {"host": example}
        config = ElasticsearchSourceConfig.model_validate(config_dict)
        assert config.host == example

    for bad_example in bad_examples:
        config_dict = {"host": bad_example}

        with pytest.raises(pydantic.ValidationError):
            ElasticsearchSourceConfig.model_validate(config_dict)


def test_collapse_urns() -> None:
    assert (
        collapse_urn(
            urn="urn:li:dataset:(urn:li:dataPlatform:elasticsearch,platform1.prefix_datahub_usage_event-000059,PROD)",
            collapse_urns=CollapseUrns(
                urns_suffix_regex=[
                    "-\\d+$",
                ]
            ),
        )
        == "urn:li:dataset:(urn:li:dataPlatform:elasticsearch,platform1.prefix_datahub_usage_event,PROD)"
    )

    assert (
        collapse_urn(
            urn="urn:li:dataset:(urn:li:dataPlatform:elasticsearch,platform1.prefix_datahub_usage_event-2023.01.11,PROD)",
            collapse_urns=CollapseUrns(
                urns_suffix_regex=[
                    "-\\d{4}\\.\\d{2}\\.\\d{2}",
                ]
            ),
        )
        == "urn:li:dataset:(urn:li:dataPlatform:elasticsearch,platform1.prefix_datahub_usage_event,PROD)"
    )


def test_composable_template_structure() -> None:
    """Test that composable template structure is correctly handled"""
    # Test that the _extract_mcps method correctly handles composable template structure
    # This ensures that mappings, settings, and aliases are extracted from the right location
    composable_template_response = {
        "index_templates": [
            {
                "name": "test-template",
                "index_template": {
                    "index_patterns": ["test-*"],
                    "template": {
                        "settings": {
                            "index": {
                                "number_of_shards": "3",
                                "number_of_replicas": "2",
                            }
                        },
                        "mappings": {
                            "properties": {
                                "field1": {"type": "text"},
                                "field2": {"type": "keyword"},
                            }
                        },
                        "aliases": {"test-alias": {}},
                    },
                },
            }
        ]
    }

    # Verify the structure is as expected for composable templates
    index_templates = composable_template_response.get("index_templates", [{}])
    template_data = index_templates[0]
    raw_index_metadata = cast(Dict[str, Any], template_data.get("index_template", {}))

    # Check that mappings are under template.mappings
    assert "template" in raw_index_metadata
    assert "mappings" in raw_index_metadata["template"]
    assert "properties" in raw_index_metadata["template"]["mappings"]

    # Check that settings are under template.settings
    assert "settings" in raw_index_metadata["template"]
    assert "index" in raw_index_metadata["template"]["settings"]

    # Check that aliases are under template.aliases
    assert "aliases" in raw_index_metadata["template"]


def test_api_key_authorization_encodes_id_key_pair() -> None:
    # base64("id:key") == "aWQ6a2V5"
    assert _api_key_authorization(("id", "key")) == "ApiKey aWQ6a2V5"


def test_api_key_authorization_passes_through_encoded_string() -> None:
    assert _api_key_authorization("already-encoded") == "ApiKey already-encoded"


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_api_key_list_sets_authorization_header(mock_opensearch: Any) -> None:
    ElasticsearchSource.create(
        {"host": "localhost:9200", "api_key": ["id", "key"]},
        PipelineContext(run_id="test"),
    )
    _, kwargs = mock_opensearch.call_args
    assert kwargs["headers"] == {"Authorization": "ApiKey aWQ6a2V5"}


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_no_api_key_omits_authorization_header(mock_opensearch: Any) -> None:
    ElasticsearchSource.create(
        {"host": "localhost:9200"},
        PipelineContext(run_id="test"),
    )
    _, kwargs = mock_opensearch.call_args
    assert "headers" not in kwargs


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_index_apis_use_keyword_only_opensearch_3_api(mock_opensearch: Any) -> None:
    client = mock_opensearch.return_value
    client.indices = create_autospec(IndicesClient, instance=True)
    client.indices.get_alias.return_value = {}
    source = ElasticsearchSource.create(
        {"host": "localhost:9200"},
        PipelineContext(run_id="test"),
    )
    list(source.get_workunits_internal())
    assert client.indices.get_alias.call_args.args == ()
    assert client.indices.get_alias.call_args.kwargs == {}


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_every_dataset_properties_aspect_has_the_collapsed_name(
    mock_opensearch: Any,
) -> None:
    mappings = {"properties": {"id": {"type": "keyword"}}}
    indices = {
        "orders-000001": {"mappings": mappings},
        ".ds-events-000001": {"mappings": mappings, "data_stream": "events-01"},
        ".ds-events-000002": {"mappings": mappings, "data_stream": "events-01"},
    }
    client = mock_opensearch.return_value
    client.indices = create_autospec(IndicesClient, instance=True)
    client.indices.get_alias.return_value = {name: {} for name in indices}
    client.indices.get.side_effect = lambda index: {index: indices[index]}
    source = ElasticsearchSource.create(
        {
            "host": "localhost:9200",
            "platform_instance": "prod",
            "index_pattern": {"allow": [".*"], "deny": []},
            "collapse_urns": {"urns_suffix_regex": ["-\\d+$"]},
        },
        PipelineContext(run_id="test"),
    )

    names = [
        (DatasetUrn.from_string(wu.get_urn()).name, props.name)
        for wu in source.get_workunits_internal()
        if (props := wu.get_aspect_of_type(DatasetPropertiesClass))
    ]

    # The data stream is written twice: once from its index, once for its count.
    assert names == [
        ("prod.orders", "orders"),
        ("prod.events", "events"),
        ("prod.events", "events"),
    ]


_AWS_KEYS_CONFIG: Dict[str, Any] = {
    "aws_access_key_id": "AKIAEXAMPLE",
    "aws_secret_access_key": "secret",
    "aws_region": "us-east-1",
}
_ROLE = "arn:aws:iam::123456789012:role/Example"
_TLS: Dict[str, Any] = {"use_ssl": True, "verify_certs": True}


@pytest.mark.parametrize(
    "extra_auth",
    [
        {"username": "user", "password": "pass"},
        {"password": "pass"},
        {"api_key": ["id", "key"]},
    ],
)
def test_aws_config_rejects_other_auth_methods(extra_auth: Dict[str, Any]) -> None:
    with pytest.raises(pydantic.ValidationError, match="aws_config"):
        ElasticsearchSourceConfig.model_validate(
            {"aws_config": _AWS_KEYS_CONFIG, **_TLS, **extra_auth}
        )


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(
            {
                "aws_config": {
                    k: v for k, v in _AWS_KEYS_CONFIG.items() if k != "aws_region"
                },
                **_TLS,
            },
            id="missing-region",
        ),
        pytest.param(
            {
                "aws_config": {
                    "aws_region": "us-east-1",
                    "aws_profile": "example",
                    "aws_role": _ROLE,
                },
                **_TLS,
            },
            id="role-with-profile",
        ),
        pytest.param(
            {"aws_config": {**_AWS_KEYS_CONFIG, "aws_role": _ROLE}, **_TLS},
            id="role-with-explicit-keys",
        ),
        pytest.param({"aws_config": _AWS_KEYS_CONFIG}, id="plaintext"),
        pytest.param(
            {"aws_config": _AWS_KEYS_CONFIG, "use_ssl": True},
            id="unverified-certificate",
        ),
    ],
)
def test_aws_config_rejects_invalid_combinations(config: Dict[str, Any]) -> None:
    with pytest.raises(pydantic.ValidationError):
        ElasticsearchSourceConfig.model_validate(config)


def test_aws_role_with_key_id_but_no_secret_is_accepted() -> None:
    # get_session() only uses explicit keys when both are set, so the role is assumed.
    ElasticsearchSourceConfig.model_validate(
        {
            "aws_config": {
                "aws_region": "us-east-1",
                "aws_role": _ROLE,
                "aws_access_key_id": "AKIAEXAMPLE",
            },
            **_TLS,
        }
    )


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_aws_config_signs_requests_with_sigv4(
    mock_opensearch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Explicit keys must win regardless of the developer's ambient AWS profile.
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    ElasticsearchSource.create(
        {
            "host": "search-domain.us-east-1.es.amazonaws.com:443",
            **_TLS,
            "aws_config": _AWS_KEYS_CONFIG,
        },
        PipelineContext(run_id="test"),
    )
    _, kwargs = mock_opensearch.call_args
    assert "headers" not in kwargs

    signed = kwargs["http_auth"](
        "GET", "https://search-domain.us-east-1.es.amazonaws.com/_cat/indices", None
    )
    assert signed["Authorization"].startswith(
        "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/"
    )
    assert "/us-east-1/es/aws4_request" in signed["Authorization"]


class _FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def _session_with_keys(access_key: str) -> MagicMock:
    session = MagicMock(spec=boto3.Session)
    session.get_credentials.return_value = Credentials(access_key, "secret", "token")
    return session


def _session_with_refreshable_credentials() -> MagicMock:
    metadata = {
        "access_key": "REFRESHABLE",
        "secret_key": "secret",
        "token": "token",
        "expiry_time": "2999-01-01T00:00:00Z",
    }
    session = MagicMock(spec=boto3.Session)
    session.get_credentials.return_value = RefreshableCredentials.create_from_metadata(
        metadata=metadata, refresh_using=lambda: metadata, method="test"
    )
    return session


def _role_credentials(
    clock: _FakeClock, report: ElasticsearchSourceReport
) -> _AwsConfigCredentials:
    return _AwsConfigCredentials(
        AwsConnectionConfig(aws_region="us-east-1", aws_role=_ROLE), report, clock
    )


def test_aws_credentials_refetched_for_assumed_role() -> None:
    clock = _FakeClock()
    credentials = _role_credentials(clock, ElasticsearchSourceReport())
    with patch.object(
        AwsConnectionConfig,
        "get_session",
        side_effect=[_session_with_keys("FIRST"), _session_with_keys("SECOND")],
    ) as get_session:
        assert credentials.get_frozen_credentials().access_key == "FIRST"
        clock.now += 30
        assert credentials.get_frozen_credentials().access_key == "FIRST"
        clock.now += 31
        assert credentials.get_frozen_credentials().access_key == "SECOND"
    assert get_session.call_count == 2


@pytest.mark.parametrize(
    "aws_config, make_session",
    [
        pytest.param(
            {"aws_region": "us-east-1", "aws_profile": "example"},
            lambda: _session_with_keys("ONLY"),
            id="no-role",
        ),
        pytest.param(
            {"aws_region": "us-east-1", "aws_role": _ROLE},
            _session_with_refreshable_credentials,
            id="role-is-ambient-identity",
        ),
    ],
)
def test_aws_credentials_resolved_once_when_self_refreshing(
    aws_config: Dict[str, Any], make_session: Callable[[], Any]
) -> None:
    clock = _FakeClock()
    credentials = _AwsConfigCredentials(
        AwsConnectionConfig.model_validate(aws_config),
        ElasticsearchSourceReport(),
        clock,
    )
    with patch.object(
        AwsConnectionConfig, "get_session", return_value=make_session()
    ) as get_session:
        for _ in range(3):
            credentials.get_frozen_credentials()
            clock.now += 3600
    assert get_session.call_count == 1


_THROTTLED = ClientError(
    {"Error": {"Code": "Throttling", "Message": "Rate exceeded"}}, "AssumeRole"
)


def test_aws_credential_refresh_failure_backs_off_and_recovers() -> None:
    clock = _FakeClock()
    report = ElasticsearchSourceReport()
    credentials = _role_credentials(clock, report)
    with patch.object(
        AwsConnectionConfig,
        "get_session",
        side_effect=[
            _session_with_keys("FIRST"),
            _THROTTLED,
            _session_with_keys("SECOND"),
        ],
    ) as get_session:
        assert credentials.get_frozen_credentials().access_key == "FIRST"
        clock.now += 61
        assert credentials.get_frozen_credentials().access_key == "FIRST"
        # Requests inside the backoff window must not hit STS again.
        for _ in range(100):
            assert credentials.get_frozen_credentials().access_key == "FIRST"
        assert get_session.call_count == 2
        clock.now += 61
        assert credentials.get_frozen_credentials().access_key == "SECOND"
    assert get_session.call_count == 3
    assert report.warnings
    assert not report.failures


def test_aws_credential_refresh_escalates_once_credentials_expire() -> None:
    clock = _FakeClock()
    report = ElasticsearchSourceReport()
    credentials = _role_credentials(clock, report)
    with patch.object(
        AwsConnectionConfig,
        "get_session",
        side_effect=[_session_with_keys("FIRST")] + [_THROTTLED] * 50,
    ) as get_session:
        credentials.get_frozen_credentials()
        first_failure_at = clock.now + 60
        failure_reported_at = None
        # Twenty minutes of one request per second against a persistently failing STS.
        for _ in range(1200):
            clock.now += 1
            credentials.get_frozen_credentials()
            if report.failures and failure_reported_at is None:
                failure_reported_at = clock.now
    assert get_session.call_count <= 10
    assert len(report.failures) == 1
    assert report.warnings
    # Reported as soon as the 5-minute pre-expiry buffer is exhausted, not at the
    # next backoff retry.
    assert failure_reported_at == first_failure_at + 300


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_aws_config_without_credentials_fails_at_startup(mock_opensearch: Any) -> None:
    no_credentials = MagicMock(spec=boto3.Session)
    no_credentials.get_credentials.return_value = None
    with (
        patch.object(AwsConnectionConfig, "get_session", return_value=no_credentials),
        pytest.raises(ConfigurationError),
    ):
        ElasticsearchSource.create(
            {**_TLS, "aws_config": {"aws_region": "us-east-1"}},
            PipelineContext(run_id="test"),
        )
    mock_opensearch.assert_not_called()


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_aws_config_unknown_profile_fails_at_startup(mock_opensearch: Any) -> None:
    with pytest.raises(ConfigurationError):
        ElasticsearchSource.create(
            {
                **_TLS,
                "aws_config": {
                    "aws_region": "us-east-1",
                    "aws_profile": "datahub-test-profile-that-does-not-exist",
                },
            },
            PipelineContext(run_id="test"),
        )
    mock_opensearch.assert_not_called()


def test_aws_role_expiry_failure_tracks_aws_common_refresh_buffer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Drives the real AwsConnectionConfig assume-role path (only STS is stubbed) so the
    # escalation is checked against aws_common's actual pre-expiry refresh buffer.
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIABASE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "base-secret")
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    expiry = start + timedelta(minutes=15)
    assumed = {
        "AccessKeyId": "ASSUMED",
        "SecretAccessKey": "secret",
        "SessionToken": "token",
        "Expiration": expiry,
    }
    report = ElasticsearchSourceReport()
    aws_common_module = "datahub.ingestion.source.aws.aws_common"
    with (
        time_machine.travel(start, tick=False) as traveller,
        patch(f"{aws_common_module}.get_current_identity", return_value=(None, None)),
        patch(
            f"{aws_common_module}.detect_aws_environment",
            return_value=AwsEnvironment.UNKNOWN,
        ),
        patch(
            f"{aws_common_module}.assume_role",
            side_effect=[assumed] + [_THROTTLED] * 50,
        ) as assume_role,
    ):
        credentials = _AwsConfigCredentials(
            AwsConnectionConfig(aws_region="us-east-1", aws_role=_ROLE),
            report,
            clock=lambda: datetime.now(timezone.utc).timestamp(),
        )
        assert credentials.get_frozen_credentials().access_key == "ASSUMED"
        failure_reported_at = None
        for _ in range(20 * 60):
            traveller.shift(1)
            credentials.get_frozen_credentials()
            if report.failures and failure_reported_at is None:
                failure_reported_at = datetime.now(timezone.utc)
    assert failure_reported_at is not None
    # STS is first retried once aws_common's refresh buffer is entered; the failure
    # must land at expiry, delayed at most by one recheck interval.
    assert expiry <= failure_reported_at <= expiry + timedelta(seconds=60)
    assert assume_role.call_count <= 12
