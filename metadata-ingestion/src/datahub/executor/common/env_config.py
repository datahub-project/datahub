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

import os
from typing import Optional

from datahub.configuration.env_var import (
    Doc,
    EnvVarGroup,
    declare_env_var,
)

# ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH keeps its original name on purpose:
# renaming it would silently change behaviour for deployments that already set it.
DEFAULT_GMS_PAYLOAD_MAX_LENGTH = 15368520


def string_to_bool(string: str) -> bool:
    return string.lower() == "true"


ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH = declare_env_var(
    "ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH",
    default="15368520",
    doc=Doc(
        summary=(
            "Largest payload, in bytes, the executor will send to GMS in one request. "
            "Keeps its legacy ACRYL_ prefix so deployments that already set it keep "
            "working."
        ),
        group=EnvVarGroup.EXECUTOR,
        format="integer",
    ),
)


def get_payload_max_length() -> int:
    val = os.environ.get("ACRYL_EXECUTOR_GMS_PAYLOAD_MAX_LENGTH")  # noqa: TID251  # not yet behind an EnvVar
    return int(val) if val and val.isdigit() else DEFAULT_GMS_PAYLOAD_MAX_LENGTH


BUNDLED_VENV_PATH = declare_env_var(
    "DATAHUB_BUNDLED_VENV_PATH",
    default="/opt/datahub/venvs",
    doc=Doc(
        summary=(
            "Directory holding the pre-built ingestion virtualenvs bundled into the "
            "executor image."
        ),
        group=EnvVarGroup.EXECUTOR,
    ),
)


def get_bundled_venv_path() -> str:
    return os.environ.get("DATAHUB_BUNDLED_VENV_PATH", "/opt/datahub/venvs")  # noqa: TID251  # not yet behind an EnvVar


DEPENDENCY_RESOLUTION_ENABLED = declare_env_var(
    "INGESTION_DEPENDENCY_RESOLUTION_ENABLED",
    default="true",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Whether the executor resolves a recipe's plugin dependencies before running "
            "it."
        ),
        group=EnvVarGroup.EXECUTOR,
    ),
)


def get_dependency_resolution_enabled() -> bool:
    return string_to_bool(
        os.environ.get("INGESTION_DEPENDENCY_RESOLUTION_ENABLED", "true")  # noqa: TID251  # not yet behind an EnvVar
    )


EXECUTOR_PRINT_SUBPROCESS_LOGS = declare_env_var(
    "DATAHUB_EXECUTOR_PRINT_SUBPROCESS_LOGS",
    default="true",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Whether the ingestion subprocess's own output is echoed into the executor's "
            "logs."
        ),
        group=EnvVarGroup.EXECUTOR,
    ),
)


def get_print_subprocess_logs() -> bool:
    return string_to_bool(
        os.environ.get("DATAHUB_EXECUTOR_PRINT_SUBPROCESS_LOGS", "true")  # noqa: TID251  # not yet behind an EnvVar
    )


EXTRA_PIP_REQUIREMENTS_ENABLED_ENV = "INGESTION_EXTRA_PIP_REQUIREMENTS_ENABLED"
EXTRA_PIP_REQUIREMENTS_ALLOWLIST_ENV = "INGESTION_EXTRA_PIP_REQUIREMENTS_ALLOWLIST"

EXTRA_PIP_REQUIREMENTS_ENABLED = declare_env_var(
    "INGESTION_EXTRA_PIP_REQUIREMENTS_ENABLED",
    default="true",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Whether recipes may request extra pip requirements. Set to false to stop a "
            "recipe installing arbitrary packages into the run's virtualenv."
        ),
        group=EnvVarGroup.EXECUTOR,
    ),
)


def get_extra_pip_requirements_enabled() -> bool:
    return string_to_bool(os.environ.get(EXTRA_PIP_REQUIREMENTS_ENABLED_ENV, "true"))  # noqa: TID251  # not yet behind an EnvVar


EXTRA_PIP_REQUIREMENTS_ALLOWLIST = declare_env_var(
    "INGESTION_EXTRA_PIP_REQUIREMENTS_ALLOWLIST",
    doc=Doc(
        summary=(
            "Comma-separated package names a recipe's extra pip requirements are "
            "restricted to. Unset means no restriction."
        ),
        group=EnvVarGroup.EXECUTOR,
    ),
)


def get_extra_pip_requirements_allowlist() -> Optional[str]:
    """The raw allowlist, or None when the operator has not set one (no restriction)."""
    value = os.environ.get(EXTRA_PIP_REQUIREMENTS_ALLOWLIST_ENV)  # noqa: TID251  # not yet behind an EnvVar
    if value is None or not value.strip():
        return None
    return value
