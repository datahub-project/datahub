import sys
import warnings
from types import ModuleType


def alias_to_shared_engine(old_name: str, new_module: ModuleType) -> None:
    # Replacing the sys.modules entry (rather than re-exporting names) makes the
    # old import path return the very module object the engine runs, so
    # ``mock.patch("<old path>.X")`` still patches the code that executes.
    warnings.warn(
        f"{old_name} is deprecated and will be removed in a future release; "
        f"import {new_module.__name__} instead.",
        DeprecationWarning,
        stacklevel=3,
    )
    sys.modules[old_name] = new_module
