"""Randomized multi-run checks of ODCS data contract placement (see
odcs_placement_fuzz). Runs a fixed set of seeds; set ODCS_PLACEMENT_FUZZ_SEEDS
to run more, e.g. 2000 before changing the placement logic."""

import os

import pytest

from tests.unit.odcs.odcs_placement_fuzz import check, generate

SEEDS = int(os.environ.get("ODCS_PLACEMENT_FUZZ_SEEDS", "40"))
# Seeds that once broke a requirement, one or two per kind of failure:
# an unreadable file's contracts stale-removed (125, 1832); a failed lookup
# (216, 53); a contract kept after a failed lookup moved by a hold (76, 352); a
# failed build after another contract moved off its table (564, 1105); an
# entry whose id changed, with its new contract unwritten, losing the old one to
# another entry of the same contract (705, 1861).
REGRESSION_SEEDS = [53, 76, 125, 216, 352, 564, 705, 1105, 1832, 1861]


def _allowed(violation: dict) -> bool:
    # Documented limit: when schema entries share a data contract urn, the table
    # the losing entry is bound to may be left without a contract, with a warning.
    return (
        violation["kind"] == "table-emptied"
        and violation.get("shared_urn", False)
        and violation.get("shared_urn_reported", False)
    )


@pytest.mark.parametrize("seed", sorted(set(range(SEEDS)) | set(REGRESSION_SEEDS)))
def test_contract_placement_holds_its_requirements(seed: int) -> None:
    scenario = generate(seed)
    violations = [v for v in check(scenario) if not _allowed(v)]
    assert not violations, (scenario, violations)
