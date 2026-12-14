#!/usr/bin/env python3
"""Convert Playwright seed fixtures from MCE (proposedSnapshot) to MCP entries, in place.

Why: MCE fixtures are Avro-JSON and need format-specific translation before the MCP
endpoints accept them (union wrappers, nulls, platformSchema variants). The seeder used
to carry ~200 lines of that translation plus a "second pass" for the aspects the legacy
endpoint silently dropped. Storing fixtures as MCP JSON removes the whole layer: one
ingestProposalBatch call, no conversion, nothing to drop.

Each snapshot aspect is validated and normalized through its generated datahub class
(the same code path the ingestion framework uses), so Pegasus union handling comes from
the schema rather than hand-written heuristics. An aspect its class rejects is kept
verbatim (nulls stripped) and reported: the legacy endpoint used to drop those silently,
so a warning here is data that was never actually seeded in CI either.

Existing MCP entries are left untouched; the script is idempotent.

Usage (from e2e-test/ui/playwright, with a venv that has the datahub library):
    ../../../metadata-ingestion/venv/bin/python scripts/mce_to_mcp.py test-data/data.json tests/*/fixtures/data.json
"""

import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from datahub.emitter.serialization_helper import post_json_transform, pre_json_transform
from datahub.metadata import schema_classes

INDENT = 2
_AVRO_NS = "com.linkedin.pegasus2avro."
_PEGASUS_NS = "com.linkedin."


def canonicalize_union_keys(value: Any) -> Any:
    """Rewrite Avro-namespaced union keys to the Pegasus form so post_json_transform can
    take everything to Avro exactly once (it would double-prefix an Avro key)."""
    if isinstance(value, dict):
        return {
            (k.replace(_AVRO_NS, _PEGASUS_NS, 1) if k.startswith(_AVRO_NS) else k): canonicalize_union_keys(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [canonicalize_union_keys(v) for v in value]
    return value


def union_keys(value: Any, acc: Dict[str, int]) -> None:
    """Multiset of union-branch keys (com.linkedin.*), namespace-normalized."""
    if isinstance(value, dict):
        for k, v in value.items():
            if k.startswith(_PEGASUS_NS):
                key = k.replace(_AVRO_NS, _PEGASUS_NS, 1)
                acc[key] = acc.get(key, 0) + 1
            union_keys(v, acc)
    elif isinstance(value, list):
        for v in value:
            union_keys(v, acc)

# Avro record fullname (as it appears as the key in MCE aspect wrappers) -> generated class.
_CLASS_BY_FULLNAME: Dict[str, Any] = {}
for _name in dir(schema_classes):
    _cls = getattr(schema_classes, _name)
    _schema = getattr(_cls, "RECORD_SCHEMA", None)
    _fullname = getattr(_schema, "fullname", None)
    if isinstance(_fullname, str):
        _CLASS_BY_FULLNAME[_fullname] = _cls


def strip_nulls(value: Any) -> Any:
    """Pegasus JSON expresses an unset optional field by absence; an explicit null is rejected
    by the MCP endpoint ("Null cannot be cast to String"). Avro-JSON MCEs carry many."""
    if isinstance(value, dict):
        return {k: strip_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [strip_nulls(v) for v in value if v is not None]
    return value


def aspect_name_for(fullname: str, cls: Optional[Any]) -> str:
    if cls is not None and hasattr(cls, "get_aspect_name"):
        try:
            return cls.get_aspect_name()
        except Exception:
            pass
    # "MLFeatureProperties" -> "mlFeatureProperties", "SchemaMetadata" -> "schemaMetadata"
    simple = fullname.rsplit(".", 1)[-1]
    i = 0
    while i < len(simple) and simple[i].isupper():
        i += 1
    if i <= 1:
        return simple[:1].lower() + simple[1:]
    return simple[: i - 1].lower() + simple[i - 1 :]


def normalize_mcp_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """Existing MCP entries: turn a GenericAspect {value: "<json string>"} into the readable
    aspect.json form and strip nulls inside it (an explicit null is rejected by the endpoint)."""
    aspect = entry.get("aspect")
    if isinstance(aspect, dict) and isinstance(aspect.get("value"), str):
        try:
            entry = dict(entry)
            entry["aspect"] = {"json": strip_nulls(json.loads(aspect["value"]))}
        except json.JSONDecodeError:
            pass
    elif isinstance(aspect, dict) and "json" in aspect:
        entry = dict(entry)
        entry["aspect"] = {"json": strip_nulls(aspect["json"])}
    return strip_nulls(entry)


def convert_entry(entry: Dict[str, Any], source: str) -> List[Dict[str, Any]]:
    if "proposedSnapshot" not in entry:
        return [normalize_mcp_entry(entry)]
    snapshot_wrapper = entry["proposedSnapshot"]
    out: List[Dict[str, Any]] = []
    for _snapshot_type, snapshot in snapshot_wrapper.items():
        urn = snapshot["urn"]
        entity_type = urn.split(":")[2]
        for wrapper in snapshot.get("aspects", []):
            for fullname, raw in wrapper.items():
                # Fixtures mix the Pegasus namespace (com.linkedin.X) and the Avro one
                # (com.linkedin.pegasus2avro.X); generated classes carry the Avro fullname.
                cls = _CLASS_BY_FULLNAME.get(fullname) or _CLASS_BY_FULLNAME.get(
                    fullname.replace("com.linkedin.", "com.linkedin.pegasus2avro.", 1)
                )
                name = aspect_name_for(fullname, cls)
                # Key aspects are derived from the URN by EntityService on first write; an
                # explicit copy arriving later collides on the primary key and is rejected.
                if name.endswith("Key"):
                    continue
                value: Any
                if cls is not None:
                    try:
                        # from_obj() reads Avro-JSON, whose union keys are com.linkedin.pegasus2avro.*.
                        # Fixtures mostly carry Pegasus keys (com.linkedin.*); an unrecognized union
                        # key is NOT an error — avro silently picks the first branch, which turned
                        # KafkaSchema into Schemaless and StringType into BooleanType. Take the input
                        # to Avro keys first (post_json_transform, the library's inverse), and bring
                        # to_obj()'s Avro keys back to Pegasus with pre_json_transform, as the MCP
                        # emitter does.
                        avro_json = post_json_transform(canonicalize_union_keys(raw))
                        value = pre_json_transform(cls.from_obj(avro_json).to_obj())
                        before: Dict[str, int] = {}
                        after: Dict[str, int] = {}
                        union_keys(raw, before)
                        union_keys(value, after)
                        if before != after:
                            print(
                                f"WARN {source}: {urn} {name}: union branches changed "
                                f"{sorted(k.rsplit('.', 1)[-1] for k in before)} -> "
                                f"{sorted(k.rsplit('.', 1)[-1] for k in after)}"
                            )
                    except Exception as e:  # noqa: BLE001 - report and keep the data
                        print(f"WARN {source}: {urn} {name}: not valid {fullname} ({str(e)[:100]}); kept raw")
                        value = raw
                else:
                    print(f"WARN {source}: {urn} {name}: unknown aspect class {fullname}; kept raw")
                    value = raw
                out.append(
                    {
                        "entityType": entity_type,
                        "entityUrn": urn,
                        "changeType": "UPSERT",
                        "aspectName": name,
                        "aspect": {"json": strip_nulls(value)},
                    }
                )
    return out


def convert_file(path: Path) -> None:
    entries = json.loads(path.read_text())
    if not isinstance(entries, list):
        print(f"skip {path}: not a JSON list")
        return
    mce_count = sum(1 for e in entries if "proposedSnapshot" in e)
    converted: List[Dict[str, Any]] = []
    for entry in entries:
        converted.extend(convert_entry(entry, str(path)))
    if converted == entries:
        print(f"ok   {path}: already normalized MCP ({len(entries)} entries)")
        return
    path.write_text(json.dumps(converted, indent=INDENT) + "\n")
    print(f"done {path}: {mce_count} MCE -> {len(converted) - (len(entries) - mce_count)} MCPs ({len(converted)} entries total)")


def main(argv: List[str]) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    for arg in argv[1:]:
        convert_file(Path(arg))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
