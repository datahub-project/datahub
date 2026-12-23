from typing import Optional

import pytest

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.source.aws_messaging.mapper import (
    AwsRegionKey,
    shared_browse_path,
)
from datahub.metadata.schema_classes import BrowsePathEntryClass, BrowsePathsV2Class


@pytest.mark.parametrize("instance", ["123456789012", None])
def test_shared_browse_path_uses_container_platform_instance(
    instance: Optional[str],
) -> None:
    key = AwsRegionKey(
        region="us-east-1", platform="lambda", instance=instance, env="PROD"
    )

    workunit = shared_browse_path(key)

    assert not workunit.is_primary_source
    assert workunit.get_urn() == key.as_urn()
    aspect = workunit.get_aspect_of_type(BrowsePathsV2Class)
    assert aspect is not None
    if instance:
        instance_urn = make_dataplatform_instance_urn("lambda", instance)
        assert aspect.path == [BrowsePathEntryClass(id=instance_urn, urn=instance_urn)]
    else:
        assert aspect.path == []
