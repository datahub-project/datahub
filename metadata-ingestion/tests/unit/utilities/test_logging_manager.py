import io
import logging
import logging.config

import pytest

from datahub.sql_parsing.sqlglot_utils import get_dialect, parse_statement
from datahub.utilities import logging_manager
from datahub.utilities.logging_manager import (
    DATAHUB_PACKAGES,
    configure_logging,
    get_log_buffer,
)


@pytest.mark.parametrize("debug", [False, True])
def test_sqlglot_messages_are_hidden_from_the_run_log_unless_debug(
    debug: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # configure_logging closes and replaces these handlers; give it stand-ins.
    for logger in [logging.getLogger(), *map(logging.getLogger, DATAHUB_PACKAGES)]:
        monkeypatch.setattr(logger, "handlers", [])
        monkeypatch.setattr(logger, "level", logger.level)
        monkeypatch.setattr(logger, "propagate", logger.propagate)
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


def test_sqlglot_messages_are_hidden_with_a_custom_log_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Stand-in for a custom config's handlers; shared logging state stays untouched.
    stream = io.StringIO()
    monkeypatch.setattr(
        logging.getLogger(), "handlers", [logging.StreamHandler(stream)]
    )
    monkeypatch.setattr(logging_manager, "_reset_logging", lambda: None)
    monkeypatch.setattr(logging.config, "fileConfig", lambda *args, **kwargs: None)
    monkeypatch.setenv("DATAHUB_SUPPRESS_LOGGING_MANAGER", "0")
    monkeypatch.setenv("DATAHUB_LOG_CONFIG_FILE", "custom-logging.ini")

    with configure_logging(debug=False):
        logging.getLogger("sqlglot").warning(
            "'CALL p('custom.config@example.com')' contains unsupported syntax."
        )

    assert "sqlglot message hidden" in stream.getvalue()
    assert "custom.config@example.com" not in stream.getvalue()
