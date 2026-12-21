"""Regression checks for stale output, invalid examples, and malformed markers."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from jsonschema.exceptions import ValidationError
from jsonschema.validators import validator_for

import generate


class GenerationTest(unittest.TestCase):
    def test_skill_milestone_summary_requires_a_string(self) -> None:
        config: dict[str, generate.Json] = {
            "checker": "agent_skills",
            "versions": [{"period": "2026-08-03", "label": "Unversioned", "summary": 123,
                          "source": "https://example.org/spec"}],
        }
        with self.assertRaises(ValueError):
            generate.versions_table(config)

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

    def test_examples_with_duplicate_keys_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            generate.load_example("name: a\nname: b\n", "yaml")
        with self.assertRaises(ValueError):
            generate.load_example('{"name": "a", "name": "b"}', "json")
        self.assertEqual(generate.load_example("name: a\nother: b\n", "yaml"), {"name": "a", "other": "b"})
        merged = generate.load_example("base: &b {x: 1, y: 2}\nchild:\n  <<: *b\n  y: 3\n", "yaml")
        self.assertEqual(merged["child"], {"x": 1, "y": 3})
        node = generate.load_example("a: &self\n  name: n\n  me: *self\n", "yaml")
        self.assertIs(node["a"]["me"], node["a"])
        with self.assertRaises(ValueError):
            generate.load_example("child:\n  <<: {x: 1}\n  y: 2\n  y: 3\n", "yaml")

    def test_page_marker_without_a_generator_fails(self) -> None:
        page = generate.REPO / "docs/standards/apache-ossie.md"
        original = page.read_text()
        try:
            page.write_text(original + "\n<!-- generated:orphan start -->\n\nold\n\n<!-- generated:orphan end -->\n")
            with self.assertRaisesRegex(ValueError, "orphan"), contextlib.redirect_stdout(io.StringIO()):
                generate.generate("ossie", check=True)
        finally:
            page.write_text(original)

    def test_malformed_markers_fail_instead_of_losing_prose(self) -> None:
        for page in [
            "No markers",
            "<!-- generated:x end --><!-- generated:x start -->",
            "<!-- generated:x start --><!-- generated:x start --><!-- generated:x end -->",
            "<!-- generated:x start --><!-- generated:x end --><!-- generated:x end -->",
        ]:
            with self.assertRaises(ValueError):
                generate.replace_block(page, "x", "new")


class FenceTest(unittest.TestCase):
    def test_fence_is_the_shortest_safe_length(self) -> None:
        self.assertEqual(generate.fenced("# Title", "markdown"), "```markdown\n# Title\n```")
        self.assertEqual(generate.fenced("a\n```yaml\nb\n```", "markdown"), "````markdown\na\n```yaml\nb\n```\n````")


class CatalogTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Path(directory.name)
        self.root = self.repo / "sources"
        (self.root / "versions").mkdir(parents=True)
        for path in (generate.ROOT / "versions").glob("*.yaml"):
            (self.root / "versions" / path.name).write_bytes(path.read_bytes())
        (self.root / "catalog.yaml").write_bytes((generate.ROOT / "catalog.yaml").read_bytes())
        self.page = self.repo / generate.OVERVIEW
        self.page.parent.mkdir(parents=True)
        self.page.write_text("Intro\n<!-- generated:catalog start -->\n<!-- generated:catalog end -->\nEnd\n")
        for name, value in [("ROOT", self.root), ("REPO", self.repo)]:
            self.enterContext(patch.object(generate, name, value))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))

    def add_manifest(self, standard: str) -> Path:
        path = self.root / "versions" / f"{standard}.yaml"
        path.write_text(yaml.safe_dump({
            "page": f"docs/standards/{standard}.md",
            "last_checked": "2026-12-07",
            "catalog": {
                "name": "New standard page", "context": "Task guidance",
                "group": "format", "steward": "Project maintainers",
                "status": "Development format.",
            },
            "versions": [{
                "label": "0.9", "period": "2026-12-01",
                "sources": ["https://example.org/spec/0.9"],
            }],
        }))
        return path

    def test_check_detects_catalog_drift_without_writing(self) -> None:
        original = self.page.read_text()
        self.assertFalse(generate.generate_catalog(check=True))
        self.assertEqual(self.page.read_text(), original)
        self.assertTrue(generate.generate_catalog(check=False))
        self.assertTrue(generate.generate_catalog(check=True))
        generated = self.page.read_text()
        self.assertTrue(generated.startswith("Intro\n"))
        self.assertTrue(generated.endswith("End\n"))
        ossie = yaml.safe_load((self.root / "versions/ossie.yaml").read_text())
        ossie_current = ossie["catalog"]["current_version"]
        self.assertIn(f"[{ossie_current}]", generated)
        ossie_last = ossie["versions"][-1]["label"]
        if ossie_last != ossie_current:
            self.assertNotIn(f"[{ossie_last}]", generated)
        okf = yaml.safe_load((self.root / "versions/okf.yaml").read_text())
        okf_current = okf["catalog"]["current_version"]
        okf_entry = next(v for v in okf["versions"] if v["label"] == okf_current)
        self.assertIn(f"[{okf_current}]({okf_entry['sources'][-1]})", generated)
        config_path = self.root / "versions/okf.yaml"
        config = yaml.safe_load(config_path.read_text())
        config["versions"][-1]["label"] = "0.4"
        config["catalog"]["current_version"] = "0.4"
        config_path.write_text(yaml.safe_dump(config))
        self.assertFalse(generate.generate_catalog(check=True))
        self.assertEqual(self.page.read_text(), generated)

    def test_new_manifest_appears_and_replaces_catalog_only_entry(self) -> None:
        self.assertTrue(generate.generate_catalog(check=False))
        self.add_manifest("agent-skills")
        self.assertFalse(generate.generate_catalog(check=True))
        self.assertTrue(generate.generate_catalog(check=False))
        text = self.page.read_text()
        self.assertIn("[New standard page](agent-skills.md)", text)
        self.assertIn("[0.9](https://example.org/spec/0.9) (2026-12-01)", text)
        self.assertNotIn("https://agentskills.io/specification", text)
        self.add_manifest("another-standard")
        self.assertIn("[New standard page](another-standard.md)", generate.catalog_table())

    def test_new_page_can_reuse_its_existing_catalog_metadata(self) -> None:
        path = self.add_manifest("agent-skills")
        config = yaml.safe_load(path.read_text())
        del config["catalog"]
        path.write_text(yaml.safe_dump(config))
        text = generate.catalog_table()
        self.assertIn("[Agent Skills](agent-skills.md)", text)
        self.assertNotIn("[Agent Skills](https://agentskills.io/specification)", text)
        self.assertIn("[0.9](https://example.org/spec/0.9)", text)

    def test_catalog_without_separate_version_dates(self) -> None:
        text = generate.catalog_table()
        self.assertIn("[Unversioned](https://agents.md/): Markdown convention.", text)
        self.assertIn("[RDF / SKOS / OWL / SHACL](rdf.md)", text)
        self.assertIn(
            "[RDF 1.1 Concepts](https://www.w3.org/TR/2014/REC-rdf11-concepts-20140225/) (2014-02-25): Recommendation",
            text,
        )
        self.assertNotIn("()", text)

    def test_incomplete_manifest_and_unknown_groups_fail(self) -> None:
        path = self.add_manifest("new-standard")
        config = yaml.safe_load(path.read_text())
        config["catalog"]["group"] = "unknown"
        path.write_text(yaml.safe_dump(config))
        with self.assertRaises(ValueError):
            generate.catalog_table()
        del config["catalog"]
        path.write_text(yaml.safe_dump(config))
        with self.assertRaises(KeyError):
            generate.catalog_table()

    def test_standard_selection_also_checks_overview(self) -> None:
        with patch.object(generate, "generate", return_value=True) as standard:
            with patch.object(sys, "argv", ["generate.py", "--standard", "ossie", "--check"]):
                self.assertEqual(generate.main(), 1)
            standard.assert_called_once_with("ossie", True)
        self.assertTrue(generate.generate_catalog(check=False))
        with patch.object(sys, "argv", ["generate.py", "--standard", "overview", "--check"]):
            self.assertEqual(generate.main(), 0)


if __name__ == "__main__":
    unittest.main()
