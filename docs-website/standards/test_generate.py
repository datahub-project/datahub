"""Regression checks for stale output, invalid examples, and schema comparisons."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from jsonschema.exceptions import ValidationError

import generate


class GenerationTest(unittest.TestCase):
    def test_check_detects_drift_without_writing_and_regeneration_repairs_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            root = repo / "sources"
            root.mkdir()
            (root / "versions").mkdir()
            config = yaml.safe_load((generate.ROOT / "versions/ossie.yaml").read_text())
            config["page"] = "page.md"
            for item in [*config["snapshots"], *config["examples"]]:
                destination = root / item["file"]
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes((generate.ROOT / item["file"]).read_bytes())
            (root / "versions/ossie.yaml").write_text(yaml.safe_dump(config))
            page = repo / "page.md"
            page.write_text((generate.REPO / "docs/standards/apache-ossie.md").read_text())
            with (
                patch.object(generate, "ROOT", root),
                patch.object(generate, "REPO", repo),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                self.assertTrue(generate.generate("ossie", check=True))
                changed = page.read_text().replace("sql: order_id", "sql: stale")
                page.write_text(changed)
                self.assertFalse(generate.generate("ossie", check=True))
                self.assertEqual(page.read_text(), changed)
                self.assertTrue(generate.generate("ossie", check=False))
                self.assertTrue(generate.generate("ossie", check=True))

                example = root / config["examples"][0]["file"]
                example.write_text(example.read_text().replace('"0.3.0.dev0"', '"0.1.1"'))
                with self.assertRaises(ValidationError):
                    generate.generate("ossie", check=True)

                example.write_text("reviewed_on: 2026-12-01\n")
                with self.assertRaises(TypeError):
                    generate.generate("ossie", check=True)

                pin = root / config["snapshots"][0]["file"]
                pin.write_text("{}")
                with self.assertRaises(ValueError):
                    generate.generate("ossie", check=True)

    def test_diff_keeps_constraints_and_ignores_editorial_changes(self) -> None:
        schema: dict[str, generate.Json] = {
            "type": "object",
            "properties": {"name": {"type": "string", "description": "Original"}},
            "required": ["name"],
            "$defs": {"Choice": {"type": "string", "enum": ["A"]}},
        }
        changed = generate.mapping(json.loads(json.dumps(schema)))
        generate.mapping(generate.mapping(changed["properties"])["name"])["description"] = "Edited"
        self.assertEqual(generate.fields(schema), generate.fields(changed))
        generate.mapping(generate.mapping(changed["$defs"])["Choice"])["enum"] = ["A", "B"]
        self.assertNotEqual(generate.fields(schema)["Choice"], generate.fields(changed)["Choice"])
        changed["required"] = []
        self.assertNotEqual(
            generate.fields(schema)["Document"], generate.fields(changed)["Document"]
        )
        literal: dict[str, generate.Json] = {
            "const": {"description": "Must be retained"},
            "properties": {"title": {"type": "string", "description": "Annotation"}},
        }
        self.assertEqual(
            generate.constraints(literal),
            {
                "const": {"description": "Must be retained"},
                "properties": {"title": {"type": "string"}},
            },
        )

    def test_malformed_markers_fail_instead_of_losing_prose(self) -> None:
        for page in ["No markers", "<!-- generated:x end --><!-- generated:x start -->"]:
            with self.assertRaises(ValueError):
                generate.replace_block(page, "x", "new")

    def test_plain_word_rules(self) -> None:
        cases: list[tuple[generate.Json, str]] = [
            ({"type": "array", "items": {"$ref": "#/$defs/Metric"}}, "list of `Metric`"),
            ({"type": "string", "minLength": 1}, "text, not empty"),
            ({"type": "string", "enum": ["A", "B", "C"]}, "one of `A`, `B`, `C`"),
            ({"type": "string", "const": "0.3.0.dev0"}, 'must be `"0.3.0.dev0"`'),
            ({"type": "object", "required": ["a", "b"], "additionalProperties": False},
             "object; requires `a`, `b`; no other keys"),
            ({"uniqueItems": True}, "no repeats"),
            ({"anyOf": [{"required": ["sql"]}, {"required": ["dialects"]}]},
             "needs `sql` or `dialects`"),
            ({"type": "array", "items": {"type": "array", "items": {"type": "string"},
                                         "minItems": 1, "uniqueItems": True}},
             "list of (list of text; at least 1 item; no repeats)"),
        ]
        for rule, words in cases:
            with self.subTest(rule=rule):
                self.assertEqual(generate.describe(rule), words)
        with self.assertRaises(ValueError):
            generate.describe({"newValidationKeyword": 1})

    def test_breaking_and_added_classification(self) -> None:
        cases: list[tuple[generate.Json, generate.Json, bool]] = [
            ({"enum": ["A"]}, {"enum": ["A", "B"]}, False),
            ({"enum": ["A", "B"]}, {"enum": ["A"]}, True),
            ({"type": "string", "enum": ["A", "B"]}, {"type": "string", "minLength": 1}, False),
            ({"required": ["dialects"]},
             {"anyOf": [{"required": ["sql"]}, {"required": ["dialects"]}]}, False),
            ({"required": ["a"]}, {"required": ["a", "b"]}, True),
            ({"required": ["a", "b"]}, {"required": ["a"]}, False),
            ({"type": "string"}, {"type": "string", "minLength": 1}, True),
            ({"minItems": 2}, {"minItems": 1}, False),
            ({"type": "string"}, {"type": ["string", "null"]}, False),
            ({"type": "string"}, {"type": "object"}, True),
            ({"const": "old"}, {"const": "new"}, True),
            ({"type": "array"}, {"type": "array", "uniqueItems": True}, True),
            ({"items": {"type": "string"}}, {"items": {"type": "string", "minLength": 1}}, True),
            ({"additionalProperties": True}, {"additionalProperties": False}, True),
            ({"additionalProperties": False}, {"additionalProperties": True}, False),
        ]
        for before, after, breaking in cases:
            with self.subTest(before=before, after=after):
                self.assertEqual(generate.narrows(before, after), breaking)
        old: dict[str, generate.Json] = {"Document": {}, "Document.old_key": {"type": "string"}}
        new: dict[str, generate.Json] = {"Document": {}, "Document.new_key": {"type": "string"}}
        self.assertEqual(generate.change_group("Document.old_key", old, new), "Breaking")
        self.assertEqual(generate.change_group("Document.new_key", old, new), "Breaking")
        self.assertEqual(generate.change_group("Document.new_key", {"Document": {}}, new), "Added")
        new["Document"] = {"required": ["new_key"]}
        self.assertEqual(generate.change_group("Document.new_key", {"Document": {}}, new), "Breaking")

    def diff(self, before: dict[str, generate.Json], after: dict[str, generate.Json]) -> str:
        config: dict[str, generate.Json] = {
            "repository": "https://example.com/standard",
            "snapshots": [{"id": pin, "label": pin, "commit": pin, "upstream_path": "schema.json"}
                          for pin in ["before", "after"]],
        }
        return generate.diff_tables(config, {"before": before, "after": after})

    def test_generated_split_orders_breaking_first_without_raw_blocks(self) -> None:
        output = self.diff(
            {"type": "object", "properties": {"removed": {"type": "string"}}},
            {"type": "object", "properties": {"added": {"type": "integer"}},
             "$defs": {"NewObject": {"type": "object"}}},
        )
        self.assertLess(output.index("#### Breaking"), output.index("#### Added"))
        self.assertLess(output.index("`Document.removed`"), output.index("#### Added"))
        self.assertGreater(output.index("`NewObject`"), output.index("#### Added"))
        self.assertNotIn("<details>", output)
        self.assertNotIn("```json", output)

    def test_property_rename_is_one_row_in_the_same_object(self) -> None:
        output = self.diff(
            {"properties": {"dialects": {"type": "array", "items": {"type": "string"}}}},
            {"properties": {"nonportable_dialects": {"type": "array", "items": {"type": "string"}}}},
        )
        self.assertIn("Renamed `Document.dialects` → `Document.nonportable_dialects`", output)
        self.assertEqual(output.count("| Renamed"), 1)
        self.assertNotIn("Absent", output)

        unrelated = self.diff(
            {"properties": {"a": {"properties": {"old": {"type": "string"}}}, "b": {}}},
            {"properties": {"a": {}, "b": {"properties": {"new": {"type": "string"}}}}},
        )
        self.assertNotIn("Renamed", unrelated)
        ambiguous = self.diff(
            {"properties": {"a": {"type": "string"}, "b": {"type": "string"}}},
            {"properties": {"c": {"type": "string"}}},
        )
        self.assertNotIn("Renamed", ambiguous)

    def test_definition_rename_keeps_rule_changes_and_normalizes_references(self) -> None:
        before: dict[str, generate.Json] = {
            "properties": {"custom_extensions": {"$ref": "#/$defs/CustomExtension"}},
            "$defs": {"CustomExtension": {"type": "object", "properties": {
                "vendor_name": {"type": "string"}, "data": {"type": "string"}}}},
        }
        after: dict[str, generate.Json] = {
            "properties": {"nonportable_extensions": {"$ref": "#/$defs/NonportableExtension"}},
            "$defs": {"NonportableExtension": {"type": "object", "properties": {
                "vendor_name": {"type": "string"}, "data": {"type": "object"}}}},
        }
        output = self.diff(before, after)
        self.assertIn("Renamed `CustomExtension` → `NonportableExtension`", output)
        self.assertIn("Renamed `Document.custom_extensions` → `Document.nonportable_extensions`", output)
        row = next(line for line in output.splitlines() if "Renamed `CustomExtension`" in line)
        self.assertIn("`data`: text", row)
        self.assertIn("`data`: object", row)
        self.assertNotIn("`CustomExtension.data`", output)
        self.assertNotIn("`NonportableExtension.data`", output)
        self.assertNotIn("Absent", output)

    def test_added_and_removed_definitions_cover_their_children(self) -> None:
        output = self.diff(
            {"$defs": {"Removed": {"type": "object", "properties": {"old": {"type": "string"}}}}},
            {"$defs": {"Added": {"type": "object", "properties": {"new": {"type": "boolean"}}}}},
        )
        self.assertIn("`Removed`", output)
        self.assertIn("`Added`", output)
        self.assertIn("`old`: text", output)
        self.assertIn("`new`: true or false", output)
        self.assertNotIn("`Removed.old`", output)
        self.assertNotIn("`Added.new`", output)

    def test_current_reference_resolves_root_aliases_and_enum_definitions(self) -> None:
        schema = json.loads((generate.ROOT / "schemas/ossie/0.3.0.dev0@43b84be.json").read_text())
        output = generate.reference_tables(schema)
        for name in ["Document", "Dataset", "Field", "Metric", "Relationship", "Expression",
                     "NonportableExtension", "FieldExtendedMetadata", "MetricExtendedMetadata", "AIContext"]:
            self.assertIn(f"### {name}\n", output)
        document = output.split("### Document\n", 1)[1].split("###", 1)[0]
        self.assertIn("list of `Dataset`", document)
        self.assertNotIn("SemanticModel.properties", document)
        self.assertIn("one of `higher_is_better`, `lower_is_better`, `neutral`", output)
        self.assertIn("needs `sql` or `nonportable_dialects`", output)
        self.assertNotIn("### SemanticModel\n", output)
        self.assertIn("internal `SemanticModel` definition", document)
        self.assertNotIn("Any value of this type", output)
        self.assertIn("—", document)

        schema["$defs"]["SemanticModel"]["properties"]["internal_only"] = {"type": "string"}
        self.assertIn("### SemanticModel\n", generate.reference_tables(schema))

    def test_matrix_prioritizes_structural_errors_over_version_constants(self) -> None:
        schema: dict[str, generate.Json] = {
            "type": "object", "properties": {
                "version": {"const": "new"}, "data": {"type": "object"}, "kind": {"const": "model"}},
        }
        self.assertEqual(generate.validation_result({"version": "old"}, schema),
                         "Only the version string differs")
        self.assertEqual(generate.validation_result({"version": "old", "data": "text"}, schema),
                         "Fail: data: needs object (and the version string)")
        self.assertEqual(generate.validation_result({"version": "new", "data": "text"}, schema),
                         "Fail: data: needs object")
        self.assertEqual(generate.validation_result({"version": "new", "kind": "other"}, schema),
                         'Fail: kind: must be `"model"`')
        generate.mapping(schema["properties"])["version"] = generate.mapping(schema["properties"]).pop("version")
        self.assertIn("(and the version string)",
                      generate.validation_result({"version": "old", "data": "text"}, schema))

    def test_matrix_exposes_different_outcomes_under_same_version(self) -> None:
        config = yaml.safe_load((generate.ROOT / "versions/ossie.yaml").read_text())
        schemas = {pin["id"]: json.loads((generate.ROOT / pin["file"]).read_text())
                   for pin in config["snapshots"]}
        documents = {example["file"]: yaml.safe_load((generate.ROOT / example["file"]).read_text())
                     for example in config["examples"]}
        for example in config["examples"]:
            self.assertEqual(generate.validation_result(documents[example["file"]], schemas[example["schema"]]), "Pass")
        current = documents["examples/ossie/minimal.yaml"]
        self.assertTrue(generate.validation_result(current, schemas["0.3.0.dev0@1b1ebb6"]).startswith("Fail:"))
        self.assertEqual(generate.validation_result(current, schemas["0.3.0.dev0@43b84be"]), "Pass")
        matrix = generate.example_matrix(config, schemas, documents)
        self.assertIn("unknown key `nonportable_dialects`", matrix)


if __name__ == "__main__":
    unittest.main()
