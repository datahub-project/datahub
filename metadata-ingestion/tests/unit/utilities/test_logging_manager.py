import logging

import pytest

from datahub.sql_parsing.sqlglot_utils import get_dialect, parse_statement
from datahub.utilities.logging_manager import configure_logging, get_log_buffer


@pytest.mark.parametrize("debug", [False, True])
def test_sqlglot_messages_are_hidden_from_the_run_log_unless_debug(
    debug: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATAHUB_SUPPRESS_LOGGING_MANAGER", "0")
    email = f"jane.doe.{debug}@example.com"

    with configure_logging(debug=debug):
        # sqlglot logs this query while falling back to a Command.
        parse_statement(f"CALL my_dataset.proc('{email}')", get_dialect("bigquery"))
        logging.getLogger("datahub.test").warning("a datahub warning stays as is")
        log = get_log_buffer().format_lines()

    assert "a datahub warning stays as is" in log
    assert (email in log) == debug
    assert ("sqlglot message hidden" in log) != debug
