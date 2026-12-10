"""Check ODCS examples with the validator class used by the ingestion source."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError


def contract_errors(path: Path, schema: Mapping[str, object]) -> list[ValidationError]:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    # YAML timestamps and non-finite numbers are not JSON Schema instance values.
    json.dumps(document, allow_nan=False)
    return list(Draft202012Validator(schema).iter_errors(document))


def error_locations(errors: list[ValidationError]) -> set[tuple[str, str]]:
    locations: set[tuple[str, str]] = set()
    for error in errors:
        path = "/" + "/".join(str(part) for part in error.absolute_path)
        if error.validator == "required":
            # Name the missing property, so "/" + "required" can't match a different missing field.
            missing = [name for name in error.validator_value if name not in error.instance]
            path = path.rstrip("/") + "/" + ",".join(missing)
        locations.add((path, str(error.validator)))
        # oneOf/anyOf place the useful field error inside their branch contexts.
        locations.update(error_locations(error.context))
    return locations


def check_contract(
    path: Path,
    schema: Mapping[str, object],
    expected_error: tuple[str, str] | None = None,
) -> None:
    errors = contract_errors(path, schema)
    if expected_error is not None:
        if expected_error not in error_locations(errors):
            raise ValueError(f"{path}: expected {expected_error}, got {error_locations(errors)}")
    elif errors:
        raise errors[0]
