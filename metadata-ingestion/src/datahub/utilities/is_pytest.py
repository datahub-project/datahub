import sys

from datahub.configuration.env_vars import TEST_MODE


def is_pytest_running() -> bool:
    return "pytest" in sys.modules and TEST_MODE.get() == "1"
