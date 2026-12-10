from datahub.configuration.common import MetaError
from datahub.utilities.urns.error import InvalidUrnError

# TODO: Move all other error types to this file.


class SdkUsageError(MetaError):
    pass


class AlreadyExistsError(SdkUsageError):
    pass


class ItemNotFoundError(SdkUsageError):
    pass


class MultipleItemsFoundError(SdkUsageError):
    pass


class SchemaFieldKeyError(SdkUsageError, KeyError):
    pass


class InvalidUpstreamUrnError(SdkUsageError, InvalidUrnError):
    """A lineage input is not a URN of the entity type the setter expects.

    Subclasses ``InvalidUrnError`` so callers that already catch URN parse
    errors from these setters keep working.
    """


class IngestionAttributionWarning(Warning):
    pass


class MultipleSubtypesWarning(Warning):
    pass


class SearchFilterWarning(Warning):
    pass


class ExperimentalWarning(Warning):
    pass


class APITracingWarning(Warning):
    pass


class DataHubDeprecationWarning(DeprecationWarning):
    pass
