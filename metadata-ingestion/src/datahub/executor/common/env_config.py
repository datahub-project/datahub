# Copyright 2021 Acryl Data, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import logging
import math
import os
from dataclasses import dataclass
from typing import Dict, Optional, Union

logger = logging.getLogger(__name__)

# ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH keeps its original name on purpose:
# renaming it would silently change behaviour for deployments that already set it.
DEFAULT_GMS_PAYLOAD_MAX_LENGTH = 15368520


def string_to_bool(string: str) -> bool:
    return string.lower() == "true"


_TRUE_VALUES = frozenset({"true", "1"})
_FALSE_VALUES = frozenset({"false", "0"})


def _warn_invalid(varname: str, val: str, default: Union[bool, int, float]) -> None:
    logger.warning(f"Invalid value for {varname}: {val!r}, using default {default}")


def env_to_bool(varname: str, default: bool = True) -> bool:
    """`true` or `1` is True; `false` or `0` is False; any case, spaces ignored.
    Unset or empty returns `default`. Anything else logs a warning and returns
    `default`."""
    val = os.environ.get(varname)
    if val is None or not val.strip():
        return default
    normalized = val.strip().lower()
    if normalized in _TRUE_VALUES:
        return True
    if normalized in _FALSE_VALUES:
        return False
    _warn_invalid(varname, val, default)
    return default


def env_to_int(varname: str, default_val: int) -> int:
    """Digits 0-9 only, spaces ignored. Unset or empty returns `default_val`.
    Anything else logs a warning and returns `default_val`."""
    val = os.environ.get(varname)
    if val is None or not val.strip():
        return default_val
    digits = val.strip()
    if digits.isascii() and digits.isdigit():
        try:
            return int(digits)
        except ValueError:
            pass
    _warn_invalid(varname, val, default_val)
    return default_val


def env_to_float(varname: str, default_val: float) -> float:
    """A finite float, spaces ignored. Unset or empty returns `default_val`.
    Anything else, `nan` and `inf` included, logs a warning and returns
    `default_val`."""
    val = os.environ.get(varname)
    if val is None or not val.strip():
        return default_val
    try:
        value = float(val)
    except ValueError:
        value = math.nan
    if not math.isfinite(value):
        _warn_invalid(varname, val, default_val)
        return default_val
    return value


@dataclass(frozen=True)
class RecordedSetting:
    """A setting read from the environment, as this process parsed it."""

    env_name: str
    value: Union[bool, int, float]
    default: Union[bool, int, float]


def _record(
    registry: Dict[str, RecordedSetting],
    env_name: str,
    value: Union[bool, int, float],
    default: Union[bool, int, float],
) -> None:
    registry[env_name] = RecordedSetting(
        env_name=env_name, value=value, default=default
    )


def recorded_int(
    registry: Dict[str, RecordedSetting], env_name: str, default: int
) -> int:
    value = env_to_int(env_name, default)
    _record(registry, env_name, value, default)
    return value


def recorded_float(
    registry: Dict[str, RecordedSetting], env_name: str, default: float
) -> float:
    value = env_to_float(env_name, default)
    _record(registry, env_name, value, default)
    return value


def recorded_bool(
    registry: Dict[str, RecordedSetting], env_name: str, default: bool
) -> bool:
    value = env_to_bool(env_name, default)
    _record(registry, env_name, value, default)
    return value


def get_payload_max_length() -> int:
    return env_to_int(
        "ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH", DEFAULT_GMS_PAYLOAD_MAX_LENGTH
    )


def get_bundled_venv_path() -> str:
    return os.environ.get("DATAHUB_BUNDLED_VENV_PATH", "/opt/datahub/venvs")


def get_dependency_resolution_enabled() -> bool:
    return env_to_bool("INGESTION_DEPENDENCY_RESOLUTION_ENABLED", True)


def get_print_subprocess_logs() -> bool:
    return env_to_bool("DATAHUB_EXECUTOR_PRINT_SUBPROCESS_LOGS", True)


EXTRA_PIP_REQUIREMENTS_ENABLED_ENV = "INGESTION_EXTRA_PIP_REQUIREMENTS_ENABLED"
EXTRA_PIP_REQUIREMENTS_ALLOWLIST_ENV = "INGESTION_EXTRA_PIP_REQUIREMENTS_ALLOWLIST"


def get_extra_pip_requirements_enabled() -> bool:
    return env_to_bool(EXTRA_PIP_REQUIREMENTS_ENABLED_ENV, True)


def get_extra_pip_requirements_allowlist() -> Optional[str]:
    """The raw allowlist, or None when the operator has not set one (no restriction)."""
    value = os.environ.get(EXTRA_PIP_REQUIREMENTS_ALLOWLIST_ENV)
    if value is None or not value.strip():
        return None
    return value
