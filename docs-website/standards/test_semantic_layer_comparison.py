"""Keep the comparison's published Ossie example valid against the page's schema pin."""

from __future__ import annotations

import json
import re
import unittest

import yaml
from jsonschema.validators import validator_for

import generate


class SemanticLayerComparisonTest(unittest.TestCase):
    def test_ossie_example_matches_the_current_page_schema(self) -> None:
        config = yaml.safe_load((generate.ROOT / "versions/ossie.yaml").read_text())
        current_example = next(item for item in config["examples"] if item.get("marker") == "minimal")
        pin = next(item for item in config["snapshots"] if item["id"] == current_example["schema"])
        schema = json.loads((generate.ROOT / pin["file"]).read_text())
        page = (generate.REPO / "docs/standards/apache-ossie-vs-metricflow-lookml-cube.md").read_text()
        section = page.split("### Apache Ossie\n", 1)[1].split("\n### ", 1)[0]
        examples = re.findall(r"```yaml\n(.*?)\n```", section, flags=re.DOTALL)
        self.assertEqual(len(examples), 1)
        document = generate.mapping(yaml.safe_load(examples[0]))
        json.dumps(document, allow_nan=False)
        validator_for(schema)(schema).validate(document)
