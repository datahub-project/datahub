import logging
import pathlib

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


def test_sqlglot_messages_are_hidden_with_a_custom_log_config(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log_path = tmp_path / "run.log"
    config = tmp_path / "logging.ini"
    config.write_text(
        "[loggers]\nkeys=root\n[handlers]\nkeys=file\n[formatters]\nkeys=plain\n"
        "[logger_root]\nlevel=INFO\nhandlers=file\n"
        f"[handler_file]\nclass=FileHandler\nformatter=plain\nargs=({str(log_path)!r},)\n"
        "[formatter_plain]\nformat=%(name)s %(message)s\n"
    )
    monkeypatch.setenv("DATAHUB_SUPPRESS_LOGGING_MANAGER", "0")
    monkeypatch.setenv("DATAHUB_LOG_CONFIG_FILE", str(config))
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level

    try:
        with configure_logging(debug=False):
            parse_statement(
                "CALL my_dataset.proc('custom.config@example.com')",
                get_dialect("bigquery"),
            )
        log = log_path.read_text()
    finally:
        for handler in root.handlers[:]:
            handler.close()
            root.removeHandler(handler)
        for handler in saved_handlers:
            root.addHandler(handler)
        root.setLevel(saved_level)

    assert "sqlglot message hidden" in log
    assert "custom.config@example.com" not in log
