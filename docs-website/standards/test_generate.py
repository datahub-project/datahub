"""Regression checks for stale output, invalid examples, and malformed markers."""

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
from jsonschema.validators import validator_for

import generate


class GenerationTest(unittest.TestCase):
    def test_vendor_examples_keep_their_required_shapes_and_expressions(self) -> None:
        root = generate.ROOT
        current = yaml.safe_load((root / "examples/ossie/current-target.yaml").read_text())
        dbt = json.loads((root / "examples/ossie/dbt-1.12.json").read_text())
        snowflake = yaml.safe_load((root / "examples/ossie/snowflake-import.yaml").read_text())
        self.assertNotIn("semantic_model", current)
        dbt_model = dbt["semantic_model"][0]
        self.assertEqual(dbt_model["datasets"][0]["source"], "analytics.public.fct_orders")
        for model, dialect in [(dbt_model, "ANSI_SQL"), (snowflake, "SNOWFLAKE")]:
            expressions = [model["datasets"][0]["fields"][0]["expression"], model["metrics"][0]["expression"]]
            for expression in expressions:
                self.assertEqual(expression["dialects"][0]["dialect"], dialect)
                self.assertNotIn("sql", expression)
        config = yaml.safe_load((root / "versions/ossie.yaml").read_text())
        for pin in config["snapshots"]:
            schema = json.loads((root / pin["file"]).read_text())
            with self.subTest(pin=pin["id"]):
                self.assertFalse(validator_for(schema)(schema).is_valid(snowflake))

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
                imported_yaml = (root / "examples/ossie/snowflake-import.yaml").read_text().rstrip()
                self.assertIn("$$\n" + imported_yaml + "\n  $$", page.read_text())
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

    def test_malformed_markers_fail_instead_of_losing_prose(self) -> None:
        for page in ["No markers", "<!-- generated:x end --><!-- generated:x start -->"]:
            with self.assertRaises(ValueError):
                generate.replace_block(page, "x", "new")


class FenceTest(unittest.TestCase):
    def test_fence_is_the_shortest_safe_length(self) -> None:
        self.assertEqual(generate.fenced("# Title", "markdown"), "```markdown\n# Title\n```")
        self.assertEqual(generate.fenced("a\n```yaml\nb\n```", "markdown"), "````markdown\na\n```yaml\nb\n```\n````")


if __name__ == "__main__":
    unittest.main()
