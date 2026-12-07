"""Producer rules and consumer-resolution regressions for the pinned OKF texts."""

from __future__ import annotations

import contextlib
import io
import shutil
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

import yaml

import generate
from checks.okf import check_bundle, frontmatter, resolve_path, timestamp_valid


class OkfTest(unittest.TestCase):
    def test_yaml_core_and_invalid_frontmatter(self) -> None:
        values = frontmatter("---\ntype: on\ndate: 2026-12-07\ncount: 012\nflag: true\n---\n")
        self.assertEqual(values, {"type": "on", "date": "2026-12-07", "count": 12, "flag": True})
        for text in ("---\n[]\n---", "---\ntype: Table", "---\ntype: Table\ngenerated: {by: a, by: b}\n---"):
            with self.subTest(text=text), self.assertRaises((ValueError, yaml.YAMLError)):
                frontmatter(text)

    def test_timestamp_rules_changed_without_a_version_bump(self) -> None:
        self.assertTrue(timestamp_valid("2026-06-11T09:00:00", "0.1"))
        self.assertTrue(timestamp_valid("2026-07-24T09:00:00", "0.2-original"))
        for value in ("2026-09-23", date(2026, 9, 23)):
            self.assertTrue(timestamp_valid(value, "0.2-original"))
            self.assertFalse(timestamp_valid(value, "0.2-offset"))
            self.assertTrue(timestamp_valid(value, "0.3"))
        for value in ("2026-09-23T12:00:00+05:30", datetime(2026, 9, 23, tzinfo=timezone.utc)):
            self.assertTrue(timestamp_valid(value, "0.3"))
            self.assertTrue(timestamp_valid(value, "0.2-offset"))
        for value in ("2026-09-23T12:00:00", "2026-02-30", "2026-12-07T25:00:00Z", "2026-12-07T00:00:00+25:00", 42):
            self.assertFalse(timestamp_valid(value, "0.3"))

    def test_page_example_also_works_with_offset_requiring_02_tools(self) -> None:
        root = generate.ROOT / "examples/okf/minimal"
        for pin in ("0.2-original", "0.2-offset", "0.3"):
            with self.subTest(pin=pin):
                self.assertFalse(check_bundle(root, pin, require_version=True).errors)

    def test_runtime_is_required_only_for_attested_computations(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "computation.md"
            path.write_text("---\ntype: Attested Computation\n---\n")
            self.assertTrue(check_bundle(root, "0.2-offset").errors)
            self.assertTrue(check_bundle(root, "0.3").errors)
            path.write_text("---\ntype: Attested Computation\nruntime: postgres\n---\n")
            self.assertFalse(check_bundle(root, "0.3").errors)

    def test_reserved_files_and_concept_classification(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "orders.md").write_text("---\ntype: Table\n---\n")
            (root / "README.md").write_text("# About\n")
            self.assertEqual(check_bundle(root, "0.3").concepts, ["orders.md"])
            self.assertFalse(check_bundle(root, "0.3").errors)
            self.assertTrue(check_bundle(root, "0.2-offset").errors)
            self.assertTrue(check_bundle(root, "0.3", require_version=True).errors)
            (root / "index.md").write_text('---\nokf_version: "0.3"\ntitle: Sample\n---\n# Concepts\n')
            self.assertFalse(check_bundle(root, "0.3", require_version=True).errors)
            self.assertTrue(check_bundle(root, "0.2-offset").errors)
            (root / "nested").mkdir()
            (root / "nested/index.md").write_text('---\nokf_version: "0.3"\n---\n')
            self.assertTrue(check_bundle(root, "0.3").errors)
            (root / "nested/index.md").unlink()
            (root / "log.md").write_text("---\ntype: Log\n---\n")
            self.assertTrue(check_bundle(root, "0.3").errors)
            (root / "log.md").write_text("# History\n\n## 2026-02-30\nUpdated.\n")
            self.assertTrue(check_bundle(root, "0.3").errors)

    def test_timestamp_families_and_empty_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fields = {"type": "Table", "generated": {"by": "sample/1", "at": "2026-12-07"},
                      "verified": [{"by": "human:jane.doe", "at": "2026-12-07"}],
                      "sources": {"resource": "missing.md", "last_modified": "2026-12-07",
                                  "usage_window": {"from": "2026-12-07", "to": "2026-12-07"}},
                      "usage_window": {"from": "2026-12-07", "to": "2026-12-07"}, "stale_after": "2026-12-07"}
            path = root / "orders.md"
            path.write_text("---\n" + yaml.safe_dump(fields) + "---\n")
            self.assertFalse(check_bundle(root, "0.3").errors)
            self.assertEqual(len(check_bundle(root, "0.2-offset").errors), 8)
            path.write_text("---\ntype: Table\nstale_after: null\nverified: []\nx-other: {nested: value}\n---\n")
            self.assertFalse(check_bundle(root, "0.3").errors)
            path.write_text("---\ntype: Table\nstale_after: nonsense\n---\n")
            self.assertTrue(check_bundle(root, "0.3").errors)

    def test_paths_are_file_relative_and_external_targets_are_not_read(self) -> None:
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory).resolve()
            (root / "tables").mkdir()
            file = root / "tables/orders.md"
            file.write_text("---\ntype: Table\ncomputation: ../references/orders.sql\nexecutor: {resource: sibling.md}\nattester: {resource: /references/check.py}\n---\n")
            expected = {"tables/orders.md:computation": "references/orders.sql", "tables/orders.md:executor.resource": "tables/sibling.md", "tables/orders.md:attester.resource": "references/check.py"}
            self.assertEqual(check_bundle(root, "0.3").paths, expected)
            self.assertFalse(check_bundle(root, "0.3").errors)  # Missing targets stay valid.
            self.assertEqual(resolve_path(root, file, "other%20concept.md#part"), root / "tables/other concept.md")
            for target in ("../../secret.md", "%2e%2e/%2e%2e/secret.md", "https://example.com/file", "//example.com/file"):
                self.assertIsNone(resolve_path(root, file, target))
            secret = Path(outside) / "secret.md"
            secret.write_text("---\nmalformed: [\n---\n")
            (root / "secret.md").symlink_to(secret)
            (root / ".hidden.md").write_text(secret.read_text())
            self.assertFalse(check_bundle(root, "0.3").errors)

    def test_generation_detects_stale_blocks_and_invalid_examples(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            root = repo / "standards"
            (root / "versions").mkdir(parents=True)
            shutil.copytree(generate.ROOT / "examples/okf", root / "examples/okf")
            config = yaml.safe_load((generate.ROOT / "versions/okf.yaml").read_text())
            config["page"] = "page.md"
            (root / "versions/okf.yaml").write_text(yaml.safe_dump(config))
            page = repo / "page.md"
            page.write_text((generate.REPO / "docs/standards/okf.md").read_text())
            with patch.object(generate, "ROOT", root), patch.object(generate, "REPO", repo), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertTrue(generate.generate("okf", check=True))
                stale = page.read_text().replace("Migrate existing bundles.", "Stale guidance.")
                page.write_text(stale)
                self.assertFalse(generate.generate("okf", check=True))
                self.assertEqual(page.read_text(), stale)
                self.assertTrue(generate.generate("okf", check=False))
                self.assertTrue(generate.generate("okf", check=True))
                example = root / "examples/okf/offset-0.2/orders.md"
                example.write_text('---\ntype: Table\nstale_after: "2026-09-23"\n---\n')
                with self.assertRaises(ValueError):
                    generate.generate("okf", check=True)


if __name__ == "__main__":
    unittest.main()
