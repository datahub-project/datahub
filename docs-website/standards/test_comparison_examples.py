"""Validate comparison examples directly from the published Markdown fences."""

from __future__ import annotations

import json
import re
import tempfile
import unittest
from pathlib import Path

import yaml
from jsonschema.validators import validator_for

import generate
from checks.okf import check_bundle, frontmatter


class OkfOssieComparisonTest(unittest.TestCase):
    def test_metric_examples_match_the_standard_pages_pins(self) -> None:
        page = generate.REPO / "docs/standards/okf-vs-apache-ossie.md"
        text = page.read_text(encoding="utf-8")
        models = re.findall(r"^```yaml\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)
        self.assertEqual(len(models), 1)
        model = yaml.safe_load(models[0])
        json.dumps(model, allow_nan=False)

        config = yaml.safe_load((generate.ROOT / "versions/ossie.yaml").read_text())
        example = next(item for item in config["examples"] if item.get("marker") == "minimal")
        pin = next(item for item in config["snapshots"] if item["id"] == example["schema"])
        schema = json.loads((generate.ROOT / pin["file"]).read_text())
        validator = validator_for(schema)
        validator.check_schema(schema)
        validator(schema).validate(model)
        self.assertEqual(model["version"], config["catalog"]["current_version"])

        documents = re.findall(r"^```markdown\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)
        self.assertEqual(len(documents), 2)
        config = yaml.safe_load((generate.ROOT / "versions/okf.yaml").read_text())
        pin = next(item["rules"] for item in config["examples"] if item.get("marker") == "minimal")
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            for name, contents in zip(("index.md", "monthly-active-users.md"), documents):
                (bundle / name).write_text(contents, encoding="utf-8")
            result = check_bundle(bundle, pin, require_version=True)
            self.assertEqual(result.errors, [])
            self.assertEqual(result.concepts, ["monthly-active-users.md"])
            index = frontmatter(documents[0])
            assert index is not None
            self.assertEqual(index["okf_version"], config["catalog"]["current_version"])
