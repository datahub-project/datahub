import logging
from functools import lru_cache
from typing import Any, Optional

from datahub.utilities.java_runtime import prepare_jvm_settings

logger = logging.getLogger(__name__)


class JavaRegexUnavailableError(ImportError):
    """No JVM could be started, so java.util.regex.Pattern is not available.

    An ImportError so call sites written for a failed `from java... import` degrade
    the same way.
    """


@lru_cache(maxsize=1)
def load_java_pattern_class() -> Optional[Any]:
    """Return java.util.regex.Pattern (a dynamic JPype proxy, hence Any), starting the
    JVM on first use, or None when no JVM can be started."""
    try:
        import jpype

        if not jpype.isJVMStarted():
            jpype.startJVM(*prepare_jvm_settings())
        # JClass resolves the one class we need. jpype.imports would instead install
        # a process-wide import hook that claims `com`, `org` and other top-level
        # packages for Java, which breaks unrelated imports such as protobuf modules.
        return jpype.JClass("java.util.regex.Pattern")
    except (
        ImportError,
        RuntimeError,
        # startJVM raises jpype's JVMNotFoundException/JVMNotSupportedException when
        # no usable JVM exists; both subclass ValueError. They cannot be named here:
        # when the `import jpype` above is what failed, evaluating this tuple would
        # raise NameError on `jpype` instead of degrading gracefully.
        ValueError,
    ) as e:
        logger.warning(
            f"Java regex not available: {e}. Java-regex matching will be skipped."
        )
        return None


def java_pattern_class() -> Any:
    """Return java.util.regex.Pattern, or raise JavaRegexUnavailableError."""
    pattern = load_java_pattern_class()
    if pattern is None:
        raise JavaRegexUnavailableError("No JVM is available for Java regex matching")
    return pattern
