"""Behavior checks for the published contract and its authoring mistakes."""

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
from checks.odcs import check_contract, contract_errors, error_locations


class ODCSTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = generate.ROOT
        self.config = yaml.safe_load((self.root / "versions/odcs.yaml").read_text())
        self.schema = json.loads((self.root / self.config["snapshots"][0]["file"]).read_text())
        self.example = self.root / "examples/odcs/orders.odcs.yaml"

    def test_published_example_and_each_reproduced_mistake(self) -> None:
        check_contract(self.example, self.schema)
        for entry in self.config["examples"][1:]:
            with self.subTest(file=entry["file"]):
                expected = entry["expected_error"]
                check_contract(self.root / entry["file"], self.schema,
                               (expected["path"], expected["validator"]))

    def test_rule_is_rejected_for_missing_metric_and_repair_passes(self) -> None:
        path = self.root / "examples/odcs/rule-instead-of-metric.yaml"
        errors = contract_errors(path, self.schema)
        self.assertIn(("/schema/0/quality/0/metric", "required"), error_locations(errors))
        with tempfile.TemporaryDirectory() as directory:
            fixed = Path(directory) / "fixed.yaml"
            fixed.write_text(path.read_text().replace("rule:", "metric:"))
            check_contract(fixed, self.schema)
            with self.assertRaises(ValueError):
                check_contract(fixed, self.schema, ("/schema/0/quality/0/metric", "required"))

    def test_release_schema_rejects_combined_operators(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "combined.yaml"
            document = yaml.safe_load(self.example.read_text())
            document["schema"][0]["quality"][0]["mustBeLessThan"] = 100
            path.write_text(yaml.safe_dump(document))
            self.assertIn(("/schema/0/quality/0", "oneOf"),
                          error_locations(contract_errors(path, self.schema)))

    def test_check_detects_example_drift_and_rejects_invalid_contract(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "versions").mkdir()
            config = dict(self.config, page="page.md")
            schema = root / "schema.json"
            schema.write_bytes((self.root / config["snapshots"][0]["file"]).read_bytes())
            config["snapshots"][0] = dict(config["snapshots"][0], file="schema.json")
            for entry in config["examples"]:
                destination = root / entry["file"]
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes((self.root / entry["file"]).read_bytes())
            (root / "versions/odcs.yaml").write_text(yaml.safe_dump(config))
            page = root / "page.md"
            page.write_bytes((generate.REPO / self.config["page"]).read_bytes())
            with (patch.object(generate, "ROOT", root), patch.object(generate, "REPO", root),
                  contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO())):
                self.assertTrue(generate.generate("odcs", check=True))
                changed = page.read_text().replace("id: orders-contract", "id: stale")
                page.write_text(changed)
                self.assertFalse(generate.generate("odcs", check=True))
                self.assertEqual(page.read_text(), changed)
                self.assertTrue(generate.generate("odcs", check=False))
                example = root / config["examples"][0]["file"]
                example.write_text(example.read_text().replace("apiVersion: v3.2.0", "apiVersion: 3.2.0"))
                with self.assertRaises(ValidationError):
                    generate.generate("odcs", check=True)


if __name__ == "__main__":
    unittest.main()
