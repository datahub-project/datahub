"""Regression checks for skill portability and generated examples."""

from __future__ import annotations

import contextlib
import io
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

import generate
from checks.agent_skills import check_skill


class AgentSkillsTest(unittest.TestCase):
    def test_required_fields_and_name_rules(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "review-sql"
            root.mkdir()
            base: dict[str, object] = {"name": "review-sql", "description": "Review SQL."}
            for key in base:
                fields = {field: value for field, value in base.items() if field != key}
                (root / "SKILL.md").write_text("---\n" + yaml.safe_dump(fields) + "---\n")
                self.assertTrue(any(key in error for error in check_skill(root, "2026-08-03").errors))
            cases: list[tuple[dict[str, object], str]] = [
                ({"name": "Review-SQL"}, "lowercase"),
                ({"name": "review--sql"}, "hyphens"),
                ({"name": "-review-sql"}, "hyphens"),
                ({"name": "review-sql-"}, "hyphens"),
                ({"name": "review_sql"}, "lowercase"),
                ({"name": "données"}, "lowercase"),
                ({"name": "other-name"}, "directory"),
                ({"name": 123}, "name"),
                ({"description": " "}, "description"),
                ({"description": "d" * 1025}, "1024"),
            ]
            for overrides, expected in cases:
                fields = {**base, **overrides}
                with self.subTest(overrides=overrides):
                    (root / "SKILL.md").write_text("---\n" + yaml.safe_dump(fields) + "---\n")
                    self.assertTrue(any(expected in error for error in check_skill(root, "2026-08-03").errors))
            for length in (64, 65):
                named = Path(directory) / ("a" * length)
                named.mkdir()
                (named / "SKILL.md").write_text(f"---\nname: {named.name}\ndescription: Review SQL.\n---\n")
                self.assertEqual(bool(check_skill(named, "2026-08-03").errors), length > 64)

    def test_optional_field_types_and_limits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "review-sql"
            root.mkdir()
            valid: dict[str, object] = {
                "name": root.name, "description": "d" * 1024, "license": "Apache-2.0",
                "compatibility": "c" * 500, "allowed-tools": "Read Bash(git:*)",
                "metadata": {"version": "1.0"},
            }
            for overrides in [
                {}, {"compatibility": "c"}, {"compatibility": ""}, {"compatibility": "c" * 501},
                {"license": None}, {"compatibility": ["Python"]}, {"allowed-tools": ["Read", "Bash"]},
                {"metadata": {"version": 1}}, {"metadata": {"nested": {"key": "value"}}},
                {"metadata": {"draft": False}}, {"metadata": {1: "value"}}, {"metadata": []},
                {"context": "fork"},
            ]:
                with self.subTest(overrides=overrides):
                    (root / "SKILL.md").write_text("---\n" + yaml.safe_dump({**valid, **overrides}) + "---\n")
                    self.assertEqual(bool(check_skill(root, "2026-08-03").errors), overrides not in ({}, {"compatibility": "c"}))

    def test_frontmatter_errors_and_recommendations_are_not_hard_limits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "review-sql"
            root.mkdir()
            self.assertTrue(check_skill(root, "2026-08-03").errors)
            for text in ("# No frontmatter", "---\nname: review-sql", "---\n- item\n---\n",
                         "---\nname: review-sql\ndescription: Use when: reviewing SQL\n---\n"):
                (root / "SKILL.md").write_text(text)
                self.assertTrue(check_skill(root, "2026-08-03").errors)
            (root / "SKILL.md").write_text('---\nname: review-sql\ndescription: "Review SQL: joins"\nmetadata: {version: "1.0"}\n---\n' + "Long body.\n" * 501)
            self.assertFalse(check_skill(root, "2026-08-03").errors)
            with self.assertRaises(ValueError):
                check_skill(root, "unknown")

    def test_generation_checks_examples_and_detects_drift_without_writing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            root = repo / "standards"
            (root / "versions").mkdir(parents=True)
            shutil.copytree(generate.ROOT / "examples/agent-skills", root / "examples/agent-skills")
            config = yaml.safe_load((generate.ROOT / "versions/agent-skills.yaml").read_text())
            config["page"] = "page.md"
            (root / "versions/agent-skills.yaml").write_text(yaml.safe_dump(config))
            page = repo / "page.md"
            page.write_text((generate.REPO / "docs/standards/agent-skills.md").read_text())
            with patch.object(generate, "ROOT", root), patch.object(generate, "REPO", repo), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertTrue(generate.generate("agent-skills", check=True))
                for old in ("Review SQL queries", "Original 1.0 label", ": 2026-12-07."):
                    original = page.read_text()
                    stale = original.replace(old, "stale", 1)
                    page.write_text(stale)
                    self.assertFalse(generate.generate("agent-skills", check=True))
                    self.assertEqual(page.read_text(), stale)
                    self.assertTrue(generate.generate("agent-skills", check=False))
                    self.assertEqual(page.read_text(), original)
                reference = root / "examples/agent-skills/review-sql/references/joins.md"
                reference.write_text(reference.read_text() + "\nAdditional guidance.\n")
                self.assertFalse(generate.generate("agent-skills", check=True))
                self.assertTrue(generate.generate("agent-skills", check=False))
                self.assertIn("Additional guidance.", page.read_text())
                skill = root / "examples/agent-skills/review-sql/SKILL.md"
                skill.write_text(skill.read_text().replace("name: review-sql", "name: wrong"))
                with self.assertRaises(ValueError):
                    generate.generate("agent-skills", check=True)


if __name__ == "__main__":
    unittest.main()
