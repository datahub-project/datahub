import logging
import sys
import warnings
from types import ModuleType

logger = logging.getLogger(__name__)


def alias_to_shared_engine(old_name: str, new_module: ModuleType) -> None:
    # Replacing the sys.modules entry (rather than re-exporting names) makes the
    # old import path return the very module object the engine runs, so
    # ``mock.patch("<old path>.X")`` still patches the code that executes.
    message = (
        f"{old_name} is deprecated and will be removed in a future release; "
        f"import {new_module.__name__} instead."
    )
    warnings.warn(message, DeprecationWarning, stacklevel=3)
    # Python hides DeprecationWarning unless it is raised from __main__, so a
    # plugin importing the old path would otherwise never see it; the log line
    # reaches ingestion output.
    logger.warning(message)
    sys.modules[old_name] = new_module
