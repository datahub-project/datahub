"""Validate the skill printed in the agent mechanisms comparison."""

from __future__ import annotations

import re
import tempfile
import unittest
from pathlib import Path

from checks.agent_skills import check_skill


class AgentComparisonTest(unittest.TestCase):
    def test_embedded_skill_matches_pinned_format(self) -> None:
        page = (
            Path(__file__).resolve().parents[2]
            / "docs/standards/agent-skills-vs-agents-md-vs-mcp.md"
        )
        skills = re.findall(r"```markdown\n(---\n.*?)\n```", page.read_text(encoding="utf-8"), re.DOTALL)
        self.assertEqual(len(skills), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "check-sql-joins"
            root.mkdir()
            (root / "SKILL.md").write_text(skills[0] + "\n", encoding="utf-8")
            self.assertEqual(check_skill(root, "2026-08-03").errors, [])


if __name__ == "__main__":
    unittest.main()
