"""
Unit tests for secret masking filter.

Tests:
- Basic message masking
- Argument masking (% and {} formatting)
- Exception masking
- Large message truncation
- Thread safety
- Performance
"""

import builtins
import json
import logging
import os
import sys
import threading
import time
from io import StringIO
from logging.handlers import MemoryHandler
from types import TracebackType
from typing import Callable, Iterator, NoReturn, Optional, Union
from unittest.mock import Mock, patch

import pytest
from pythonjsonlogger.json import JsonFormatter
from sentry_sdk.utils import exceptions_from_error_tuple

from datahub.masking import (
    masking_filter as filter_module,
    secret_registry as registry_module,
)
from datahub.masking.constants import (
    CAPACITY_EXCEEDED_MESSAGE,
    CIRCUIT_OPEN_MESSAGE,
    MASKING_ERROR_MESSAGE,
)
from datahub.masking.masking_filter import (
    MaskedException,
    SecretMaskingFilter,
    StreamMaskingWrapper,
    _filterable_handlers,
    _MaskedFormat,
    install_masking_filter,
    uninstall_masking_filter,
)
from datahub.masking.secret_registry import SecretRegistry
from datahub.utilities.perf_timer import PerfTimer


@pytest.fixture
def registry():
    """Create fresh registry for each test."""
    reg = SecretRegistry()
    reg.clear()
    return reg


@pytest.fixture
def masking_filter(registry):
    """Create masking filter with test registry."""
    return SecretMaskingFilter(registry)


class TestBasicMasking:
    """Test basic secret masking functionality."""

    def test_basic_message_masking(self, registry, masking_filter):
        """Test basic secret masking in log messages."""
        # Register secret
        registry.register_secret("TEST_PASSWORD", "secret123")

        # Create log record
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Password is secret123",
            args=(),
            exc_info=None,
        )

        # Filter the record
        masking_filter.filter(record)

        # Check masking
        assert "secret123" not in record.msg
        assert "***REDACTED:TEST_PASSWORD***" in record.msg

    def test_multiple_secrets_in_message(self, registry, masking_filter):
        """Test masking multiple secrets in one message."""
        registry.register_secret("PASSWORD", "pass123")
        registry.register_secret("TOKEN", "tok456")

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Password: pass123, Token: tok456",
            args=(),
            exc_info=None,
        )

        masking_filter.filter(record)

        assert "pass123" not in record.msg
        assert "tok456" not in record.msg
        assert "***REDACTED:PASSWORD***" in record.msg
        assert "***REDACTED:TOKEN***" in record.msg

    def test_no_secrets_registered(self, masking_filter):
        """Test that filter works when no secrets are registered."""
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="This is a normal message",
            args=(),
            exc_info=None,
        )

        masking_filter.filter(record)

        assert record.msg == "This is a normal message"

    def test_empty_message(self, registry, masking_filter):
        """Test that filter handles empty messages."""
        registry.register_secret("SECRET", "value")

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="",
            args=(),
            exc_info=None,
        )

        masking_filter.filter(record)

        assert record.msg == ""


class TestFormattedMessages:
    """Test masking with formatted messages."""

    def test_percent_formatting(self, registry, masking_filter):
        """Test masking with % formatting."""
        registry.register_secret("TOKEN", "token_abc123")

        # Test % formatting
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Auth token: %s",
            args=("token_abc123",),
            exc_info=None,
        )

        masking_filter.filter(record)

        # Args should be masked
        assert "token_abc123" not in str(record.args)
        assert "***REDACTED:TOKEN***" in str(record.args)

    def test_dict_formatting(self, registry, masking_filter):
        """Test masking with dict formatting."""
        registry.register_secret("PASSWORD", "mypass")

        # Create a proper logger and log with dict formatting
        # (LogRecord expects args to be tuple, not dict)
        test_logger = logging.getLogger("test_dict")
        test_logger.addFilter(masking_filter)

        # Capture the log record
        class RecordCapture(logging.Handler):
            def __init__(self):
                super().__init__()
                self.record = None

            def emit(self, record):
                self.record = record

        handler = RecordCapture()
        test_logger.addHandler(handler)

        # Log with dict formatting
        test_logger.info("Password is %(password)s", {"password": "mypass"})

        # Check the record
        record = handler.record
        assert record is not None
        assert "mypass" not in str(record.args)

        # Cleanup
        test_logger.removeHandler(handler)
        test_logger.removeFilter(masking_filter)

    def test_multiple_args(self, registry, masking_filter):
        """Test masking with multiple arguments."""
        registry.register_secret("USER", "admin")
        registry.register_secret("PASS", "secret")

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="User: %s, Pass: %s",
            args=("admin", "secret"),
            exc_info=None,
        )

        masking_filter.filter(record)

        assert "admin" not in str(record.args)
        assert "secret" not in str(record.args)


SECRET = "s3cr3t-test-value"
ExcInfo = tuple[type[BaseException], BaseException, Optional[TracebackType]]
OptExcInfo = Union[ExcInfo, tuple[None, None, None], None]


class QueryError(Exception):
    def __init__(self, message: str, query: str) -> None:
        super().__init__(message)
        self.query = query


class ConnectError(Exception):
    def __init__(self, password: str) -> None:
        super().__init__("connect failed")
        self.password = password

    def __str__(self) -> str:
        return f"cannot connect as {self.password}"


class ApiError(Exception):
    def __init__(self, summary: str, message: str) -> None:
        super().__init__(summary)
        self.message = message


class DetailError(Exception):
    def __init__(self, summary: str, detail: str) -> None:
        super().__init__(summary)
        self.detail = detail


class UnprintableError(Exception):
    def __str__(self) -> str:
        raise RuntimeError("cannot render")


class _ExcInfoFormatter(logging.Formatter):
    """Formats only record.exc_info, as JSON formatters do."""

    def format(self, record: logging.LogRecord) -> str:
        return self.formatException(record.exc_info) if record.exc_info else ""


def _raise(error: BaseException) -> NoReturn:
    raise error


def _raise_from(cause: BaseException) -> NoReturn:
    raise QueryError("query failed", "SELECT 1") from cause


def _raise_chained(cause: BaseException, *, explicit: bool = True) -> NoReturn:
    try:
        raise cause
    except BaseException as handled:
        if explicit:
            raise QueryError("query failed", "SELECT 1") from handled
        raise QueryError("query failed", "SELECT 1")  # noqa: B904


def _raise_from_none(context: BaseException) -> NoReturn:
    try:
        raise context
    except BaseException:
        raise QueryError(f"login failed for {SECRET}", "SELECT 1") from None


def _raise_context_cycle() -> NoReturn:
    error, retry = ValueError("query failed"), ValueError(f"retry with {SECRET}")
    error.__context__, retry.__context__ = retry, error
    raise error


def _raise_group() -> NoReturn:
    members = [ValueError(f"item {i}") for i in range(20)]
    members[17].add_note(f"while connecting with {SECRET}")
    raise builtins.ExceptionGroup("batch failed", members)


def _raise_with_notes(notes: object) -> NoReturn:
    error = ValueError("query failed")
    error.__notes__ = notes  # type: ignore[assignment]
    raise error


def _exc_info(raise_it: Callable[[], object]) -> ExcInfo:
    try:
        raise_it()
    except BaseException as error:
        return type(error), error, error.__traceback__
    pytest.fail("expected an exception")


def _record(exc_info: OptExcInfo, msg: str = "query failed") -> logging.LogRecord:
    return logging.LogRecord("test", logging.ERROR, __file__, 1, msg, (), exc_info)


def _log(
    masking_filter: Optional[SecretMaskingFilter], exc_info: ExcInfo
) -> tuple[logging.LogRecord, list[str]]:
    """Log exc_info via a stdlib and an exc_info-only handler; return both outputs."""
    log = logging.Logger("test_exception_masking")
    streams: list[StringIO] = []
    for formatter in (logging.Formatter(), _ExcInfoFormatter()):
        stream = StringIO()
        handler = logging.StreamHandler(stream)
        handler.setFormatter(formatter)
        if masking_filter is not None:
            handler.addFilter(masking_filter)
        log.addHandler(handler)
        streams.append(stream)
    record = _record(exc_info)
    log.handle(record)
    return record, [stream.getvalue() for stream in streams]


@pytest.fixture
def diagnostics() -> Iterator[StringIO]:
    stream = StringIO()
    handler = logging.StreamHandler(stream)
    filter_module.logger.addHandler(handler)
    yield stream
    filter_module.logger.removeHandler(handler)


class TestExceptionMasking:
    """Test masking in exception messages."""

    def test_exception_masking(self, registry, masking_filter):
        """Test masking in exception messages."""
        registry.register_secret("SECRET", "my_secret_value")

        # Create exception with secret
        try:
            raise ValueError("Error with my_secret_value")
        except ValueError:
            exc_info = sys.exc_info()

        # Create log record with exception
        record = logging.LogRecord(
            name="test",
            level=logging.ERROR,
            pathname="",
            lineno=0,
            msg="An error occurred",
            args=(),
            exc_info=exc_info,
        )

        # Filter
        masking_filter.filter(record)

        # Exception should be masked
        assert record.exc_info is not None
        _, exc_value, _ = record.exc_info
        assert "my_secret_value" not in str(exc_value)
        assert "***REDACTED:SECRET***" in str(exc_value)

    def test_exception_with_multiple_args(self, registry, masking_filter):
        """Test masking exceptions with multiple args."""
        registry.register_secret("KEY1", "value1")
        registry.register_secret("KEY2", "value2")

        try:
            raise RuntimeError("value1", "value2")
        except RuntimeError:
            exc_info = sys.exc_info()

        record = logging.LogRecord(
            name="test",
            level=logging.ERROR,
            pathname="",
            lineno=0,
            msg="Error",
            args=(),
            exc_info=exc_info,
        )

        masking_filter.filter(record)

        assert record.exc_info is not None
        _, exc_value, _ = record.exc_info
        exc_str = str(exc_value)
        assert "value1" not in exc_str
        assert "value2" not in exc_str

    def test_exception_without_secret_passes_through(self, registry, masking_filter):
        registry.register_secret("DB_PASSWORD", SECRET)
        exc_info = _exc_info(lambda: _raise_chained(ConnectionError("reset")))

        record, outputs = _log(masking_filter, exc_info)

        assert record.exc_info is exc_info
        assert outputs == _log(None, exc_info)[1]

    def test_value_only_in_a_file_path_keeps_the_exception(
        self, registry, masking_filter
    ):
        path_part = os.path.splitext(os.path.basename(__file__))[0]
        registry.register_secret("SOURCE_FILE", path_part)
        exc_info = _exc_info(lambda: _raise(ValueError("query failed")))

        record, outputs = _log(masking_filter, exc_info)

        assert record.exc_info is exc_info
        assert record.exc_text is not None
        assert path_part not in record.exc_text
        assert "***REDACTED:SOURCE_FILE***" in record.exc_text
        assert path_part not in outputs[0]

    @pytest.mark.parametrize(
        "raise_it",
        [
            pytest.param(lambda: _raise(QueryError(SECRET, SECRET)), id="message"),
            pytest.param(lambda: _raise_from(ConnectionError(SECRET)), id="cause"),
            pytest.param(
                lambda: _raise_chained(ConnectionError(SECRET), explicit=False),
                id="context",
            ),
            pytest.param(
                lambda: _raise_from_none(ConnectionError("reset")), id="from_none"
            ),
            pytest.param(_raise_context_cycle, id="context_cycle"),
            pytest.param(lambda: _raise(ConnectError(SECRET)), id="attribute_str"),
            pytest.param(
                lambda: _raise(FileNotFoundError(2, "No such file", f"/tmp/{SECRET}")),
                id="oserror_filename",
            ),
            pytest.param(lambda: _raise(ApiError("failed", SECRET)), id="message_attr"),
            pytest.param(
                lambda: _raise(DetailError("failed", SECRET)), id="detail_attr"
            ),
            pytest.param(
                _raise_group,
                id="group_member_note",
                marks=pytest.mark.skipif(sys.version_info < (3, 11), reason="3.11+"),
            ),
            pytest.param(
                lambda: _raise_with_notes(("retrying", f"with {SECRET}")),
                id="notes_tuple",
                marks=pytest.mark.skipif(sys.version_info < (3, 11), reason="3.11+"),
            ),
            pytest.param(
                lambda: _raise_with_notes(f"with {SECRET}"),
                id="notes_str",
                marks=pytest.mark.skipif(sys.version_info < (3, 12), reason="3.12+"),
            ),
        ],
    )
    def test_secret_anywhere_in_exception_is_masked(
        self, registry, masking_filter, raise_it
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        exc_info = _exc_info(raise_it)

        record, outputs = _log(masking_filter, exc_info)

        assert not any(SECRET in output for output in outputs)
        assert record.exc_info is not None
        for exception in exceptions_from_error_tuple(record.exc_info):
            assert SECRET not in f"{exception['type']} {exception['value']}"
        original, stand_in = exc_info[1], record.exc_info[1]
        assert isinstance(stand_in, MaskedException)
        assert record.exc_info[0] is type(stand_in)
        assert type(stand_in).__name__ == type(original).__name__
        assert record.exc_info[2] is exc_info[2]
        assert (stand_in.__cause__ is None) == (original.__cause__ is None)
        assert (stand_in.__context__ is None) == (original.__context__ is None)
        assert stand_in.__suppress_context__ == original.__suppress_context__
        assert set(vars(stand_in)) <= {"__notes__"}
        assert "Traceback (most recent call last)" in outputs[1]
        assert record.exc_text and type(original).__name__ in record.exc_text

    @pytest.mark.skipif(sys.version_info < (3, 11), reason="3.11+")
    def test_replaced_group_keeps_its_members(self, registry, masking_filter):
        registry.register_secret("DB_PASSWORD", SECRET)

        record, outputs = _log(masking_filter, _exc_info(_raise_group))

        assert record.exc_info is not None
        assert isinstance(record.exc_info[1], builtins.ExceptionGroup)
        assert "ExceptionGroup: batch failed (20 sub-exceptions)" in outputs[1]
        assert "| ValueError: item 0" in outputs[1]
        values = [e["value"] for e in exceptions_from_error_tuple(record.exc_info)]
        assert "item 17\nwhile connecting with ***REDACTED:DB_PASSWORD***" in values

    def test_replaced_exception_keeps_masked_chain_and_callers_object(
        self, registry, masking_filter
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        exc_info = _exc_info(lambda: _raise_chained(ConnectionError(SECRET)))
        error, cause = exc_info[1], exc_info[1].__cause__
        assert cause is not None

        def state() -> list[tuple[object, ...]]:
            return [
                (e.args, dict(vars(e)), e.__cause__, e.__context__, e.__traceback__)
                for e in (error, cause)
            ]

        before = state()
        record, outputs = _log(masking_filter, exc_info)

        assert state() == before
        assert record.exc_info is not None
        stand_in = record.exc_info[1]
        assert stand_in is not None
        assert stand_in.__traceback__ is error.__traceback__
        assert stand_in.__cause__ is not None
        assert stand_in.__cause__.__traceback__ is cause.__traceback__
        assert record.exc_text is not None
        assert "ConnectionError: ***REDACTED:DB_PASSWORD***" in record.exc_text
        assert "QueryError: query failed" in record.exc_text
        assert record.exc_text in outputs[0]
        assert outputs[1] == f"{record.exc_text}\n"
        sentry = exceptions_from_error_tuple(record.exc_info)
        assert [(e["type"], e["value"]) for e in sentry] == [
            ("ConnectionError", "***REDACTED:DB_PASSWORD***"),
            ("QueryError", "query failed"),
        ]
        assert [e["stacktrace"] for e in sentry] == [
            e["stacktrace"] for e in exceptions_from_error_tuple(exc_info)
        ]
        again, _ = _log(masking_filter, exc_info)
        assert again.exc_info is not None
        assert type(again.exc_info[1]) is type(stand_in)

    def test_filtering_a_replaced_record_again_changes_nothing(
        self, registry, masking_filter
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        exc_info = _exc_info(lambda: _raise_chained(ConnectionError(SECRET)))
        record, _ = _log(masking_filter, exc_info)
        replaced, text = record.exc_info, record.exc_text

        masking_filter.filter(record)

        assert record.exc_info is replaced
        assert record.exc_text == text

    def test_long_chain_is_filtered_linearly(self, registry, masking_filter):
        registry.register_secret("DB_PASSWORD", SECRET)
        str_calls = 0

        class CountingError(ValueError):
            def __str__(self) -> str:
                nonlocal str_calls
                str_calls += 1
                return super().__str__()

        chain_len = sys.getrecursionlimit() + 500
        errors = [CountingError(f"attempt {i}") for i in range(chain_len)]
        errors[0] = CountingError(f"attempt 0 with {SECRET}")
        for i in range(1, chain_len):
            errors[i].__context__ = errors[i - 1]
        record = _record((CountingError, errors[-1], None))

        masking_filter.filter(record)
        replaced = record.exc_info
        masking_filter.filter(record)

        assert record.exc_info is replaced
        assert record.exc_info is not None
        assert type(record.exc_info[1]).__name__ == "CountingError"
        assert isinstance(record.exc_info[1], MaskedException)
        assert record.exc_text is not None
        assert SECRET not in record.exc_text
        # Each link is rendered a constant number of times (formatException +
        # _summary + _stand_in), not O(N^2) as traceback.format_exception_only
        # would do by re-walking the rest of the chain for every link.
        assert str_calls <= 5 * chain_len

    def test_deferred_handler_renders_the_exception_as_logged(
        self, registry, masking_filter
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        sink = StringIO()
        buffering = MemoryHandler(10, logging.CRITICAL, logging.StreamHandler(sink))
        buffering.addFilter(masking_filter)
        log = logging.Logger("test_deferred")
        log.addHandler(buffering)
        error = ValueError("query failed")

        log.error("query failed", exc_info=error)
        error.__context__ = ConnectionError(SECRET)
        buffering.flush()

        assert "ValueError: query failed" in sink.getvalue()
        assert SECRET not in sink.getvalue()

    def test_empty_exc_info_passes_through_without_diagnostics(
        self, registry, masking_filter, diagnostics
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        record = _record((None, None, None))

        masking_filter.filter(record)

        assert record.exc_info == (None, None, None)
        assert record.exc_text is None
        assert diagnostics.getvalue() == ""

    def test_exception_masking_failures_do_not_open_the_circuit(self, masking_filter):
        exc_info = _exc_info(lambda: _raise(ValueError("query failed")))
        with patch.object(
            filter_module._FORMATTER, "formatException", side_effect=MemoryError
        ):
            for _ in range(11):
                record = _record(exc_info)
                masking_filter.filter(record)
                assert record.exc_info is not None
                assert record.exc_info[0] is MaskedException
        record = _record(None, msg="ordinary message")

        masking_filter.filter(record)

        assert record.getMessage() == "ordinary message"

    def test_masking_failure_diagnostics_carry_type_names_only(
        self, registry, masking_filter, diagnostics, capsys
    ):
        registry.register_secret("DB_PASSWORD", SECRET)
        unprintable = _exc_info(lambda: _raise(UnprintableError(SECRET)))
        record, outputs = _log(masking_filter, unprintable)
        assert record.exc_info is not None
        assert record.exc_info[0] is MaskedException
        assert str(record.exc_info[1]) == MASKING_ERROR_MESSAGE
        assert record.exc_info[2] is None
        assert not any(SECRET in output for output in outputs)
        try:
            _raise(QueryError(f"login failed for {SECRET}", "SELECT 1"))
        except QueryError as error:
            with patch.object(
                filter_module._FORMATTER, "formatException", side_effect=MemoryError
            ):
                _log(masking_filter, (QueryError, error, error.__traceback__))
            with patch.object(
                masking_filter, "mask_text", side_effect=RuntimeError(SECRET)
            ):
                masking_filter._mask_args(("value",))
                masking_filter.filter(_record(None))

        logged, stderr = diagnostics.getvalue(), capsys.readouterr().err
        for output in (logged, stderr):
            assert SECRET not in output
            assert "Traceback" not in output
        assert "MemoryError" in logged
        assert "RuntimeError" in logged
        assert "RuntimeError" in stderr


class TestMessageTruncation:
    """Test automatic truncation of large messages."""

    def test_large_message_truncation(self, registry, masking_filter):
        """Test automatic truncation of large messages."""
        # Create 10KB message
        large_msg = "x" * 10000

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg=large_msg,
            args=(),
            exc_info=None,
        )

        # Filter (should truncate)
        masking_filter.filter(record)

        # Message should be truncated
        assert len(record.msg) < 10000
        assert "truncated" in record.msg

    def test_small_message_not_truncated(self, registry, masking_filter):
        """Test that small messages are not truncated."""
        small_msg = "x" * 100

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg=small_msg,
            args=(),
            exc_info=None,
        )

        masking_filter.filter(record)

        # Message should not be truncated
        assert len(record.msg) == 100
        assert "truncated" not in record.msg

    def test_custom_max_size(self):
        """Test custom maximum message size."""
        registry = SecretRegistry()
        registry.clear()

        # Create filter with small max size
        filter = SecretMaskingFilter(registry, max_message_size=100)

        large_msg = "x" * 500

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg=large_msg,
            args=(),
            exc_info=None,
        )

        filter.filter(record)

        # Should be truncated to ~100 bytes
        assert len(record.msg) < 200
        assert "truncated" in record.msg


class TestThreadSafety:
    """Test concurrent access from multiple threads."""

    def test_thread_safety(self, registry, masking_filter):
        """Test concurrent access from multiple threads."""
        errors = []

        def worker(thread_id):
            try:
                # Register secret
                registry.register_secret(f"SECRET_{thread_id}", f"value_{thread_id}")

                # Create and filter records
                for i in range(100):
                    record = logging.LogRecord(
                        name="test",
                        level=logging.INFO,
                        pathname="",
                        lineno=0,
                        msg=f"Thread {thread_id} message {i} with value_{thread_id}",
                        args=(),
                        exc_info=None,
                    )
                    masking_filter.filter(record)

                    # Verify masking
                    if f"value_{thread_id}" in record.msg:
                        errors.append(f"Thread {thread_id}: Secret not masked!")
            except Exception as e:
                errors.append(f"Thread {thread_id}: {e}")

        # Run 10 concurrent threads
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Check for errors
        assert len(errors) == 0, f"Thread safety errors: {errors}"

    def test_concurrent_registration_and_masking(self):
        """Test concurrent registration and masking."""
        registry = SecretRegistry()
        registry.clear()
        filter = SecretMaskingFilter(registry)

        errors = []

        def register_worker(thread_id):
            try:
                for i in range(50):
                    registry.register_secret(
                        f"SECRET_{thread_id}_{i}", f"val{thread_id}_{i}"
                    )
                    time.sleep(0.001)  # Small delay
            except Exception as e:
                errors.append(f"Register thread {thread_id}: {e}")

        def mask_worker(thread_id):
            try:
                for i in range(50):
                    record = logging.LogRecord(
                        name="test",
                        level=logging.INFO,
                        pathname="",
                        lineno=0,
                        msg=f"Message {i}",
                        args=(),
                        exc_info=None,
                    )
                    filter.filter(record)
                    time.sleep(0.001)  # Small delay
            except Exception as e:
                errors.append(f"Mask thread {thread_id}: {e}")

        # Start both registration and masking threads
        threads = []
        threads.extend(
            [threading.Thread(target=register_worker, args=(i,)) for i in range(5)]
        )
        threads.extend(
            [threading.Thread(target=mask_worker, args=(i,)) for i in range(5)]
        )

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(errors) == 0, f"Concurrent errors: {errors}"


class TestPerformance:
    """Test performance with many secrets and records."""

    def test_performance(self, registry, masking_filter):
        """Test performance with many secrets and records."""
        # Register 100 secrets
        for i in range(100):
            registry.register_secret(f"SECRET_{i}", f"value_{i}")

        # Process 1000 log records
        start = time.time()

        for i in range(1000):
            record = logging.LogRecord(
                name="test",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg=f"Message {i}",
                args=(),
                exc_info=None,
            )
            masking_filter.filter(record)

        duration = time.time() - start

        # Should complete in reasonable time (< 1 second)
        assert duration < 1.0, f"Performance test took {duration:.2f}s (too slow)"

    def test_pattern_rebuild_performance(self, registry, masking_filter):
        """Test that pattern is not rebuilt unnecessarily."""
        registry.register_secret("SECRET", "value")

        # First call - will build pattern
        record1 = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Message 1",
            args=(),
            exc_info=None,
        )
        masking_filter.filter(record1)

        pattern_before, _ = registry.get_pattern_and_replacements()

        # Second call - should NOT rebuild pattern
        record2 = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Message 2",
            args=(),
            exc_info=None,
        )
        masking_filter.filter(record2)

        pattern_after, _ = registry.get_pattern_and_replacements()
        assert pattern_after is pattern_before


class TestStreamWrapper:
    """Test StreamMaskingWrapper."""

    def test_stdout_wrapper(self, registry):
        """Test StreamMaskingWrapper."""
        registry.register_secret("PASSWORD", "secret_password")

        # Create wrapper
        output = StringIO()
        filter = SecretMaskingFilter(registry)
        wrapper = StreamMaskingWrapper(output, filter)

        # Write through wrapper
        wrapper.write("Password is secret_password\n")

        # Check masking
        result = output.getvalue()
        assert "secret_password" not in result
        assert "***REDACTED:PASSWORD***" in result

    def test_wrapper_flush(self, registry):
        """Test that flush works."""
        output = StringIO()
        filter = SecretMaskingFilter(registry)
        wrapper = StreamMaskingWrapper(output, filter)

        wrapper.write("test")
        wrapper.flush()  # Should not raise

        assert output.getvalue() == "test"

    def test_wrapper_non_string(self, registry):
        """Test that wrapper handles non-string writes."""
        output = StringIO()
        filter = SecretMaskingFilter(registry)
        wrapper = StreamMaskingWrapper(output, filter)

        # This should pass through without error
        # (StringIO will handle the error)
        try:
            wrapper.write(123)  # type: ignore[arg-type]
        except TypeError:
            pass  # Expected for StringIO


class TestInstallation:
    """Test filter installation and removal."""

    def setup_method(self):
        """Ensure clean state before each test."""
        uninstall_masking_filter()

    def teardown_method(self):
        """Clean up after each test."""
        uninstall_masking_filter()

    def test_install_uninstall(self):
        """Install attaches the filter to handlers; uninstall detaches it."""
        registry = SecretRegistry()
        registry.register_secret("TEST", "test_value")

        probe_handler = logging.NullHandler()
        original_format = probe_handler.format
        logging.getLogger().addHandler(probe_handler)
        try:
            install_masking_filter(registry)
            assert any(
                isinstance(f, SecretMaskingFilter) for f in probe_handler.filters
            )
            assert isinstance(probe_handler.format, _MaskedFormat)

            uninstall_masking_filter()
            assert not any(
                isinstance(f, SecretMaskingFilter) for f in probe_handler.filters
            )
            assert probe_handler.format == original_format
        finally:
            logging.getLogger().removeHandler(probe_handler)

    def test_placeholders_are_not_materialized(self):
        """Collecting handlers must not mutate loggerDict: materializing a
        PlaceHolder mid-iteration breaks the very iteration, and any thread
        creating loggers concurrently does the same."""
        logging.getLogger("mask_ph_probe.parent.child")
        assert isinstance(
            logging.root.manager.loggerDict["mask_ph_probe.parent"],
            logging.PlaceHolder,
        )
        names_before = set(logging.root.manager.loggerDict)

        _filterable_handlers()

        assert set(logging.root.manager.loggerDict) == names_before
        assert isinstance(
            logging.root.manager.loggerDict["mask_ph_probe.parent"],
            logging.PlaceHolder,
        )

    def test_lookalike_masking_namespace_is_covered(self):
        """Only datahub.masking and its dotted descendants are exempt; a
        lookalike prefix must not become an unmasked channel."""
        lookalike = logging.getLogger("datahub.maskingness.probe")
        handler = logging.NullHandler()
        lookalike.addHandler(handler)
        try:
            install_masking_filter(SecretRegistry())
            assert any(isinstance(f, SecretMaskingFilter) for f in handler.filters)
        finally:
            lookalike.removeHandler(handler)

    def test_masking_safe_handler_streams_are_not_wrapped(self):
        """Stream swapping honors the same exclusion as filter attachment:
        masking's own diagnostic channel must keep the raw stream, or the
        messages explaining a suppression would themselves be suppressed."""

        class FakeStderr:
            name = "<stderr>"

            def write(self, text):
                return len(text)

            def flush(self):
                pass

        safe_stream = FakeStderr()
        safe_handler = logging.StreamHandler(safe_stream)
        safe_logger = logging.getLogger("datahub.masking.stream_probe")
        safe_logger.addHandler(safe_handler)

        covered_stream = FakeStderr()
        covered_handler = logging.StreamHandler(covered_stream)
        covered_logger = logging.getLogger("app.stream_probe")
        covered_logger.addHandler(covered_handler)

        try:
            install_masking_filter(SecretRegistry())

            assert safe_handler.stream is safe_stream
            assert isinstance(covered_handler.stream, StreamMaskingWrapper)
        finally:
            safe_logger.removeHandler(safe_handler)
            covered_logger.removeHandler(covered_handler)

    def test_handler_on_a_replaced_stderr_keeps_its_destination(self):
        """A handler writing to the real stderr while sys.stderr has been
        replaced by something that feeds back into logging (celery's worker
        stdout redirect) must keep writing to the real stderr, masked. Pointing
        it at the wrapped replacement loops every record back into the same
        handler, and the replacement's recursion guard then drops all logging
        for the rest of the process."""

        class FakeStderr(StringIO):
            name = "<stderr>"

        real_stderr = FakeStderr()
        handler = logging.StreamHandler(real_stderr)
        probe_logger = logging.getLogger("app.redirect_probe")
        probe_logger.addHandler(handler)
        probe_logger.propagate = False

        class LoggingRedirect:
            name = None

            def write(self, text: str) -> int:
                probe_logger.warning(text)
                return len(text)

            def flush(self) -> None:
                pass

        class Config:
            def __repr__(self) -> str:
                return "Config(password=hunter2-secret-value)"

        registry = SecretRegistry()
        registry.register_secret("TOKEN", "hunter2-secret-value")
        try:
            with patch.object(sys, "stderr", LoggingRedirect()):
                install_masking_filter(registry)

                assert isinstance(handler.stream, StreamMaskingWrapper)
                assert handler.stream._original is real_stderr

                probe_logger.warning("token is hunter2-secret-value")
                probe_logger.warning(ValueError("bad hunter2-secret-value"))
                probe_logger.warning("config %r", Config())

            output = real_stderr.getvalue()
            assert output.count("***REDACTED:TOKEN***") == 3
            assert "hunter2-secret-value" not in output
        finally:
            probe_logger.removeHandler(handler)
            probe_logger.propagate = True

    def test_json_file_output_is_masked(self, tmp_path):
        """A formatter that renders exc_info and extra fields itself, writing to
        a file: a value found only in traceback paths, and a secret in a field
        the filter does not mask, in its JSON-escaped form."""
        path_value = os.path.splitext(os.path.basename(__file__))[0]
        escaped_secret = 'pa"ss-w\u00f6rd-value'
        registry = SecretRegistry()
        registry.register_secret("DB_USER", path_value)
        registry.register_secret("DB_PASSWORD", escaped_secret)
        log_file = tmp_path / "ingestion.log"
        handler = logging.FileHandler(log_file)
        handler.setFormatter(JsonFormatter("%(message)s"))
        probe_logger = logging.getLogger("app.json_file_probe")
        probe_logger.addHandler(handler)
        probe_logger.propagate = False
        try:
            install_masking_filter(registry)
            try:
                raise ValueError("query failed")
            except ValueError:
                probe_logger.exception(
                    "ingestion failed", extra={"detail": escaped_secret}
                )
        finally:
            probe_logger.removeHandler(handler)
            probe_logger.propagate = True
            handler.close()

        written = log_file.read_text()
        assert "ValueError: query failed" in written
        assert "***REDACTED:DB_USER***" in written
        assert path_value not in written
        assert '"detail": "***REDACTED:DB_PASSWORD***"' in written
        assert "ss-w" not in written

    def test_formatted_output_is_withheld_when_masking_raises(self):
        handler = logging.StreamHandler(StringIO())
        logging.getLogger().addHandler(handler)
        try:
            masking_filter = install_masking_filter(SecretRegistry())
            record = logging.LogRecord(
                "app", logging.ERROR, __file__, 1, "token %s", (SECRET,), None
            )
            with patch.object(masking_filter, "mask_text", side_effect=RuntimeError):
                assert handler.format(record) == MASKING_ERROR_MESSAGE
        finally:
            logging.getLogger().removeHandler(handler)

    def test_double_install(self):
        """Repeated installation stacks no duplicate filters or wrappers."""
        registry = SecretRegistry()
        probe_handler = logging.StreamHandler(StringIO())
        logging.getLogger().addHandler(probe_handler)
        try:
            install_masking_filter(registry)
            install_masking_filter(registry)

            masking_filters = [
                f for f in probe_handler.filters if isinstance(f, SecretMaskingFilter)
            ]
            assert len(masking_filters) == 1
            assert isinstance(probe_handler.format, _MaskedFormat)
            assert not isinstance(probe_handler.format.original, _MaskedFormat)
            assert isinstance(sys.stdout, StreamMaskingWrapper)
            assert not isinstance(sys.stdout._original, StreamMaskingWrapper)
        finally:
            logging.getLogger().removeHandler(probe_handler)

        # Cleanup
        uninstall_masking_filter()

    def test_install_with_options(self):
        """Test installation with custom options."""
        registry = SecretRegistry()
        registry.clear()

        # Install with custom options
        filter = install_masking_filter(
            secret_registry=registry, max_message_size=1000, install_stdout_wrapper=True
        )

        assert filter._max_message_size == 1000
        assert isinstance(sys.stdout, StreamMaskingWrapper)

        # Cleanup
        uninstall_masking_filter()


class TestCopyOnWrite:
    """Test copy-on-write pattern."""

    def test_copy_on_write_no_copy_needed(self, registry, masking_filter):
        """Test that copy-on-write pattern means no .copy() is needed."""
        registry.register_secret("SECRET", "secret_value")

        # Get pattern snapshot
        _, replacements = registry.get_pattern_and_replacements()

        # Change registry in another thread
        def add_secret():
            registry.register_secret("NEW_SECRET", "new_value")

        thread = threading.Thread(target=add_secret)
        thread.start()
        thread.join()

        # Original replacements dict should still be valid
        assert "secret_value" in replacements
        # New secret NOT in our snapshot (as expected)
        assert "new_value" not in replacements

    def test_version_tracking(self, registry, masking_filter):
        """Test that version tracking works correctly."""
        initial_version = registry.get_version()

        # Add a secret
        registry.register_secret("SECRET1", "value1")
        version1 = registry.get_version()
        assert version1 > initial_version

        # Add another secret
        registry.register_secret("SECRET2", "value2")
        version2 = registry.get_version()
        assert version2 > version1

        # Try to add same secret - version should not change
        registry.register_secret("SECRET1", "value1")
        version3 = registry.get_version()
        assert version3 == version2


class TestEdgeCases:
    """Test edge cases and error handling."""

    def test_none_message(self, masking_filter):
        """Test that None message is handled."""
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg=None,
            args=(),
            exc_info=None,
        )

        # Should not raise
        masking_filter.filter(record)

    def test_non_string_args(self, registry, masking_filter):
        """Test that non-string args are handled."""
        registry.register_secret("SECRET", "value")

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Test %s %d %s",
            args=("string", 123, ["list"]),
            exc_info=None,
        )

        # Should not raise
        masking_filter.filter(record)

        # Non-string args should be unchanged
        assert isinstance(record.args, tuple)
        assert record.args[1] == 123
        assert record.args[2] == ["list"]

    def test_very_short_secret(self):
        """Test that very short values are not registered as secrets."""
        registry = SecretRegistry()
        registry.clear()

        # Try to register very short values
        registry.register_secret("SHORT", "ab")
        registry.register_secret("EMPTY", "")

        # Should not be registered
        assert registry.get_count() == 0

    def test_special_characters_in_secret(self, registry, masking_filter):
        """Test that special regex characters in secrets are handled."""
        # Register secret with regex special characters
        registry.register_secret("SPECIAL", "test.$*+?[](){}^|\\")

        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="Secret: test.$*+?[](){}^|\\",
            args=(),
            exc_info=None,
        )

        masking_filter.filter(record)

        # Should be masked despite special characters
        assert "test.$*+?[](){}^|\\" not in record.msg
        assert "***REDACTED:SPECIAL***" in record.msg


class TestP1Fixes:
    """Test P1 critical fixes from production hardening review."""

    def test_stream_wrapper_reports_input_fully_consumed(self):
        """write() reports the input length so partial-write retry loops
        never re-send a suffix of the raw text."""
        registry = SecretRegistry()
        registry.register_secret("PASSWORD", "secret123")

        masking_filter = SecretMaskingFilter(registry)
        stream = StringIO()
        wrapper = StreamMaskingWrapper(stream, masking_filter)

        text = "Password is secret123"
        chars_written = wrapper.write(text)

        assert stream.getvalue() == "Password is ***REDACTED:PASSWORD***"
        assert chars_written == len(text)

    def test_stream_wrapper_type_validation(self):
        """
        P1 FIX #2: Verify write() rejects non-string types.

        The wrapper should raise TypeError for non-string input
        to maintain contract compliance.
        """
        registry = SecretRegistry()
        masking_filter = SecretMaskingFilter(registry)
        stream = StringIO()
        wrapper = StreamMaskingWrapper(stream, masking_filter)

        # Should raise TypeError for bytes
        with pytest.raises(TypeError, match="must be str"):
            wrapper.write(b"bytes data")  # type: ignore[arg-type]

        # Should raise TypeError for int
        with pytest.raises(TypeError, match="must be str"):
            wrapper.write(123)  # type: ignore[arg-type]

        # Should raise TypeError for None
        with pytest.raises(TypeError, match="must be str"):
            wrapper.write(None)  # type: ignore[arg-type]

    def test_singleton_thread_safety(self):
        """
        P1 FIX #3: Verify singleton is thread-safe under concurrent access.

        The simplified singleton pattern should only create one instance
        even when accessed concurrently from multiple threads.
        """
        # Reset singleton
        SecretRegistry.reset_instance()

        instances = []

        def get_instance():
            instance = SecretRegistry.get_instance()
            instances.append(id(instance))

        # Create 50 threads trying to get instance simultaneously
        threads = [threading.Thread(target=get_instance) for _ in range(50)]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # All should have same instance ID
        unique_instances = set(instances)
        assert len(unique_instances) == 1, (
            f"Multiple instances created: {len(unique_instances)} unique IDs"
        )
        assert len(instances) == 50, f"Expected 50 calls, got {len(instances)}"

    def test_get_secret_value_performance(self):
        """
        P2 BONUS: Verify O(1) lookup with reverse index.

        With the reverse index, lookups should be O(1) instead of O(n).
        """

        registry = SecretRegistry()

        # Register 1000 secrets
        for i in range(1000):
            registry.register_secret(f"SECRET_{i}", f"value_{i}")

        # Lookup should be fast (O(1))
        with PerfTimer() as timer:
            for i in range(1000):
                value = registry.get_secret_value(f"SECRET_{i}")
                assert value == f"value_{i}", f"Expected value_{i}, got {value}"

        # Should complete in < 10ms (O(1) lookups)
        elapsed = timer.elapsed_seconds()
        assert elapsed < 0.01, (
            f"Lookups too slow: {elapsed:.4f}s (expected <0.01s for 1000 O(1) lookups)"
        )


class TestRegexSecurityFixes:
    """Test regex injection prevention and DoS protection."""

    def test_regex_metacharacters_literal_matching(self):
        """Verify regex metacharacters are treated as literals, not operators."""
        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Test each regex metacharacter
        test_cases = [
            (
                "DOT",
                "api.key",
                "Found api.key here",
                "Found ***REDACTED:DOT*** here",
                "Found apixkey here",
                "Found apixkey here",
            ),
            (
                "STAR",
                "pass*word",
                "Using pass*word",
                "Using ***REDACTED:STAR***",
                "Using password",
                "Using password",
            ),
            (
                "PLUS",
                "key+value",
                "Set key+value",
                "Set ***REDACTED:PLUS***",
                "Set keyvalue",
                "Set keyvalue",
            ),
            (
                "QUESTION",
                "user?name",
                "Got user?name",
                "Got ***REDACTED:QUESTION***",
                "Got username",
                "Got username",
            ),
            (
                "BRACKETS",
                "data[0]",
                "Access data[0]",
                "Access ***REDACTED:BRACKETS***",
                "Access data0",
                "Access data0",
            ),
            (
                "PARENS",
                "func()",
                "Call func()",
                "Call ***REDACTED:PARENS***",
                "Call func",
                "Call func",
            ),
            (
                "PIPE",
                "a|b",
                "Choose a|b",
                "Choose ***REDACTED:PIPE***",
                "Choose a",
                "Choose a",
            ),
            (
                "CARET",
                "^start",
                "Anchor ^start",
                "Anchor ***REDACTED:CARET***",
                "Anchor start",
                "Anchor start",
            ),
        ]

        for (
            name,
            secret,
            match_text,
            expected_masked,
            no_match_text,
            expected_not_masked,
        ) in test_cases:
            registry.clear()
            registry.register_secret(name, secret)

            # Should mask literal string
            masked = masking_filter.mask_text(match_text)
            assert masked == expected_masked, (
                f"{name}: Failed to mask literal. Expected '{expected_masked}', got '{masked}'"
            )

            # Should NOT over-match similar strings
            not_masked = masking_filter.mask_text(no_match_text)
            assert not_masked == expected_not_masked, (
                f"{name}: Over-matched similar string. Expected '{expected_not_masked}', got '{not_masked}'"
            )

    def test_dos_prevention_wildcard_secrets(self):
        """Verify wildcard patterns don't cause over-masking (DoS)."""
        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Register potentially dangerous wildcards (must be >= 3 chars for registry)
        registry.register_secret("WILDCARD", "secret.*")
        registry.register_secret("PLUS", "key.+")
        registry.register_secret("STAR", "pass*")

        # Should only mask literal strings, not act as wildcards
        test_text = "Processing request 12345 with secrets and keys"
        masked = masking_filter.mask_text(test_text)

        # Should NOT mask everything (wildcards should not act as regex)
        assert masked == test_text, (
            f"Wildcard acted as regex (security issue). Expected no masking, got: {masked}"
        )

        # Should only mask literal "secret.*"
        literal_text = "Password is secret.*"
        masked = masking_filter.mask_text(literal_text)
        assert masked == "Password is ***REDACTED:WILDCARD***", (
            f"Failed to mask literal 'secret.*': {masked}"
        )

        # Should NOT match "secretABC" (wildcard should not work as regex)
        not_matching = "Password is secretABC"
        masked2 = masking_filter.mask_text(not_matching)
        assert masked2 == not_matching, (
            f"Wildcard acted as regex (should not match 'secretABC'): {masked2}"
        )

    def test_catastrophic_backtracking_prevention(self):
        """Verify complex patterns don't cause DoS via catastrophic backtracking."""

        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Patterns that would cause catastrophic backtracking if not escaped
        dangerous_patterns = [
            "(a+)+",
            "(a*)*",
            "(a|a)*",
            "(a|ab)*",
            "((a+)+)+",
        ]

        for i, pattern in enumerate(dangerous_patterns):
            registry.register_secret(f"DANGER_{i}", pattern)

        # Force pattern rebuild
        registry.get_pattern_and_replacements()

        # This should complete quickly (not hang)
        test_text = "a" * 30 + "b"

        with PerfTimer() as timer:
            masked = masking_filter.mask_text(test_text)

        # Should complete in milliseconds, not seconds
        elapsed = timer.elapsed_seconds()
        assert elapsed < 0.01, (
            f"Pattern matching too slow: {elapsed:.4f}s (possible backtracking)"
        )

        # Should not match (these are literals, not regex patterns)
        assert masked == test_text, (
            f"Pattern should not match. Expected no masking, got: {masked}"
        )

    def test_combined_metacharacters_no_regex_interpretation(self):
        """Verify combinations of metacharacters are treated as literals."""
        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Complex combinations
        registry.register_secret("COMPLEX1", "test.$*+?[](){}^|\\")
        registry.register_secret("COMPLEX2", ".*secret.*")
        registry.register_secret("COMPLEX3", "(admin|user)+")

        # Should mask exact literals only
        test_cases = [
            ("Creds: test.$*+?[](){}^|\\", "Creds: ***REDACTED:COMPLEX1***"),
            ("Found .*secret.*", "Found ***REDACTED:COMPLEX2***"),
            ("Auth (admin|user)+", "Auth ***REDACTED:COMPLEX3***"),
            # Should NOT match as regex patterns
            ("Creds: test_anything", "Creds: test_anything"),
            ("Found mysecret", "Found mysecret"),
            ("Auth admin", "Auth admin"),
        ]

        for input_text, expected in test_cases:
            masked = masking_filter.mask_text(input_text)
            assert masked == expected, (
                f"Failed for '{input_text}'. Expected '{expected}', got '{masked}'"
            )

    def test_backslash_escaping(self):
        """Verify backslashes are properly escaped and don't affect other escapes."""
        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Backslashes in various contexts
        registry.register_secret("WINDOWS_PATH", "C:\\Users\\admin\\secret.txt")
        registry.register_secret("REGEX_ESCAPE", "\\d+")
        registry.register_secret("DOUBLE_BACKSLASH", "test\\\\value")

        # Should mask exact strings only
        assert (
            masking_filter.mask_text("Path: C:\\Users\\admin\\secret.txt")
            == "Path: ***REDACTED:WINDOWS_PATH***"
        )
        assert (
            masking_filter.mask_text("Pattern: \\d+")
            == "Pattern: ***REDACTED:REGEX_ESCAPE***"
        )
        assert (
            masking_filter.mask_text("Value: test\\\\value")
            == "Value: ***REDACTED:DOUBLE_BACKSLASH***"
        )

        # Should NOT match as regex
        assert masking_filter.mask_text("Pattern: 123") == "Pattern: 123"
        assert masking_filter.mask_text("Value: testvalue") == "Value: testvalue"

    @pytest.mark.parametrize(
        "secret, render",
        [
            pytest.param('pa"ss-w\u00f6rd', lambda s: json.dumps({"pw": s}), id="json"),
            pytest.param(
                "CORP\\svc-user",
                lambda s: json.dumps(f"users: {[s]!r}"),
                id="repr_inside_json",
            ),
            pytest.param(
                'pa"ss-value',
                lambda s: json.dumps(json.dumps({"pw": s})),
                id="json_inside_json",
            ),
            pytest.param(
                "it's-secret-value",
                lambda s: repr(f'{s} "quoted"'),
                id="repr_with_both_quotes",
            ),
        ],
    )
    def test_escaped_secret_is_masked(
        self,
        registry: SecretRegistry,
        masking_filter: SecretMaskingFilter,
        secret: str,
        render: Callable[[str], str],
    ) -> None:
        registry.register_secret("DB_PASSWORD", secret)

        masked = masking_filter.mask_text(render(secret))

        assert masked == render("***REDACTED:DB_PASSWORD***")


class TestNestedConfigHandling:
    """Test secret registration from nested ConfigModel objects."""

    def test_nested_config_secrets_registered(self):
        """Verify nested configs register secrets properly."""
        from pydantic import SecretStr

        from datahub.configuration.common import ConfigModel

        registry = SecretRegistry.get_instance()
        registry.clear()

        class DatabaseConfig(ConfigModel):
            password: SecretStr

        class AppConfig(ConfigModel):
            database: DatabaseConfig

        # Create nested config
        _config = AppConfig(database=DatabaseConfig(password="nested_secret"))

        # Secret should be registered from nested model
        assert registry.has_secret("password")
        assert registry.get_secret_value("password") == "nested_secret"


class TestThreadSafetyConcurrent:
    """Test thread safety under concurrent load."""

    def test_concurrent_batch_registration(self):
        """Test batch registration from multiple threads."""
        import threading

        registry = SecretRegistry.get_instance()
        registry.clear()

        def register_batch(thread_id: int) -> None:
            secrets = {
                f"SECRET_{thread_id}_{i}": f"value_{thread_id}_{i}" for i in range(50)
            }
            registry.register_secrets_batch(secrets)

        threads = [
            threading.Thread(target=register_batch, args=(i,)) for i in range(10)
        ]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Should have 500 secrets registered (10 threads * 50 secrets)
        assert registry.get_count() == 500

    def test_concurrent_masking_during_registration(self):
        """Test masking works correctly during concurrent registration."""
        import threading
        import time

        registry = SecretRegistry.get_instance()
        registry.clear()
        masking_filter = SecretMaskingFilter(registry)

        # Pre-register some secrets
        registry.register_secret("EXISTING", "existing_value")

        results = []
        errors = []

        def register_secrets():
            try:
                for i in range(100):
                    registry.register_secret(f"NEW_{i}", f"new_value_{i}")
                    time.sleep(0.001)  # Small delay
            except Exception as e:
                errors.append(e)

        def mask_text():
            try:
                for _ in range(100):
                    # Mask existing secret
                    masked = masking_filter.mask_text("existing_value")
                    results.append(masked)
                    time.sleep(0.001)
            except Exception as e:
                errors.append(e)

        reg_thread = threading.Thread(target=register_secrets)
        mask_threads = [threading.Thread(target=mask_text) for _ in range(5)]

        reg_thread.start()
        for t in mask_threads:
            t.start()

        reg_thread.join()
        for t in mask_threads:
            t.join()

        # No errors should occur
        assert len(errors) == 0
        # All masked results should be correct
        assert all("***REDACTED:EXISTING***" in r for r in results)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


class TestIdempotency:
    def test_masking_masked_text_is_identity(self, registry, masking_filter):
        registry.register_secret("DB_PASS", "hunter2secret")
        once = masking_filter.mask_text("login with hunter2secret please")
        twice = masking_filter.mask_text(once)
        assert once == twice
        assert "hunter2secret" not in once

    def test_value_colliding_with_marker_text_does_not_corrupt_markers(
        self, registry, masking_filter
    ):
        registry.register_secret("A", "REDACTED")
        once = masking_filter.mask_text("the word REDACTED is a secret here")
        assert once == "the word ***REDACTED:A*** is a secret here"
        assert masking_filter.mask_text(once) == once

    def test_value_matching_part_of_marker_name_does_not_corrupt_markers(
        self, registry, masking_filter
    ):
        registry.register_secret("DB_PASSWORD", "trustno1secret")
        registry.register_secret("OTHER", "B_PASS")
        once = masking_filter.mask_text("pw=trustno1secret")
        assert once == "pw=***REDACTED:DB_PASSWORD***"
        assert masking_filter.mask_text(once) == once

    def test_multiline_secret_idempotent_across_layered_masking(
        self, registry, masking_filter
    ):
        key = (
            "multiline-secret-header-line\n"
            "bXVsdGlsaW5lLXNlY3JldC1ib2R5LWxpbmU\n"
            "multiline-secret-footer-line"
        )
        registry.register_secret("KEY", key)
        line_masked = "\n".join(
            masking_filter.mask_text(line) for line in f"dump:\n{key}".splitlines()
        )
        assert "bXVsdGlsaW5lLXNlY3JldC1ib2R5LWxpbmU" not in line_masked
        assert masking_filter.mask_text(line_masked) == line_masked


class TestMultiLineFragmentMasking:
    def test_each_line_of_multiline_secret_masked_in_line_stream(
        self, registry, masking_filter
    ):
        key = (
            "multiline-secret-header-line\n"
            "bXVsdGlsaW5lLXNlY3JldC1ib2R5LWxpbmU\n"
            "multiline-secret-footer-line"
        )
        registry.register_secret("GCP_KEY", key)
        for line in key.splitlines():
            masked = masking_filter.mask_text(f"stream: {line}")
            assert line not in masked
            assert "***REDACTED:GCP_KEY***" in masked


class TestMarkerSmuggling:
    def test_marker_shaped_span_does_not_shield_a_secret(
        self, registry, masking_filter
    ):
        registry.register_secret("DB_PASS", "super-secret-value")
        masked = masking_filter.mask_text("***REDACTED:super-secret-value***")
        assert "super-secret-value" not in masked

    def test_truncated_marker_does_not_shield_a_secret(self, registry, masking_filter):
        registry.register_secret("DB_PASS", "super-secret-value")
        masked = masking_filter.mask_text(
            "log ***REDACTED:DB_ then super-secret-value more ***"
        )
        assert "super-secret-value" not in masked

    def test_own_marker_is_still_skipped_whole(self, registry, masking_filter):
        registry.register_secret("DB_PASS", "super-secret-value")
        once = masking_filter.mask_text("connecting with super-secret-value")
        assert masking_filter.mask_text(once) == once

    def test_unknown_placeholder_marker_is_skipped(self, registry, masking_filter):
        registry.register_secret("DB_PASS", "super-secret-value")
        text = "***REDACTED:UNKNOWN*** trailing text"
        assert masking_filter.mask_text(text) == text


class TestSentinelIdempotency:
    def test_sentinels_are_not_rewritten_by_matching_secrets(
        self, registry, masking_filter
    ):
        registry.register_secrets_batch({"NAME_A": "SECURITY", "NAME_B": "Circuit"})
        for sentinel in (
            MASKING_ERROR_MESSAGE,
            CIRCUIT_OPEN_MESSAGE,
            CAPACITY_EXCEEDED_MESSAGE,
        ):
            assert masking_filter.mask_text(sentinel) == sentinel

    def test_secret_matching_sentinel_text_is_masked_outside_sentinels(
        self, registry, masking_filter
    ):
        registry.register_secret("NAME_A", "SECURITY")
        masked = masking_filter.mask_text(f"{MASKING_ERROR_MESSAGE} and SECURITY")
        assert masked == f"{MASKING_ERROR_MESSAGE} and ***REDACTED:NAME_A***"


class TestFailClosed:
    def test_capacity_exceeded_suppresses_all_output(self, monkeypatch):
        monkeypatch.setattr(SecretRegistry, "MAX_SECRETS", 2)
        registry = SecretRegistry()
        registry.register_secrets_batch(
            {f"KEY_{i}": f"secret-value-number-{i}" for i in range(3)}
        )
        masking_filter = SecretMaskingFilter(registry)
        assert (
            masking_filter.mask_text("text containing secret-value-number-2")
            == CAPACITY_EXCEEDED_MESSAGE
        )
        assert (
            masking_filter.mask_text("ordinary text with no secrets at all")
            == CAPACITY_EXCEEDED_MESSAGE
        )

    def test_compile_failure_never_masks_with_stale_pattern(
        self, registry, masking_filter
    ):
        registry.register_secret("OLD_KEY", "old-secret-value")
        assert "old-secret-value" not in masking_filter.mask_text(
            "text with old-secret-value"
        )
        registry.register_secret("NEW_KEY", "new-secret-value")
        with patch(
            "datahub.masking.secret_registry.re.compile",
            side_effect=RuntimeError("boom"),
        ):
            masked = masking_filter.mask_text("text with new-secret-value")
        assert masked == CIRCUIT_OPEN_MESSAGE

    def test_compile_failure_opens_circuit_permanently(self, registry, masking_filter):
        registry.register_secret("S", "somesecret123")
        with patch(
            "datahub.masking.secret_registry.re.compile",
            side_effect=RuntimeError("boom"),
        ):
            masking_filter.mask_text("text with somesecret123")
        assert (
            masking_filter.mask_text("text with somesecret123") == CIRCUIT_OPEN_MESSAGE
        )

    def test_compile_failure_logs_secret_name_not_value(self, registry, masking_filter):
        registry.register_secret("CULPRIT_KEY", "culprit-secret-value")
        with (
            patch(
                "datahub.masking.secret_registry.re.compile",
                side_effect=RuntimeError("boom"),
            ),
            patch.object(registry_module.logger, "error") as error_log,
        ):
            masking_filter.mask_text("some text")
        logged = " ".join(str(call) for call in error_log.call_args_list)
        assert "CULPRIT_KEY" in logged
        assert "culprit-secret-value" not in logged

    def test_masking_error_withholds_output(self, registry, masking_filter):
        registry.register_secret("S", "somesecret123")
        with patch.object(
            registry, "get_pattern_and_replacements", side_effect=KeyError("boom")
        ):
            assert (
                masking_filter.mask_text("text with somesecret123")
                == MASKING_ERROR_MESSAGE
            )

    def test_empty_registry_masking_is_identity_not_error(self, masking_filter):
        assert masking_filter.mask_text("no secrets registered") == (
            "no secrets registered"
        )

    def test_filter_failure_replaces_record_instead_of_passing_raw(
        self, registry, masking_filter
    ):
        registry.register_secret("S", "somesecret123")
        record = logging.LogRecord(
            "test", logging.INFO, "f.py", 1, "leaking somesecret123", None, None
        )
        record.stack_info = "stack with somesecret123"
        record.message = "leaking somesecret123"
        with patch.object(
            masking_filter, "mask_text", side_effect=RuntimeError("boom")
        ):
            assert masking_filter.filter(record) is True
        assert record.msg == MASKING_ERROR_MESSAGE
        assert record.args is None
        assert record.stack_info is None
        assert record.message == MASKING_ERROR_MESSAGE


class TestMaskBeforeTruncate:
    def test_secret_at_truncation_boundary_leaves_no_partial_secret(self, registry):
        secret = "supersecretvalue1234"
        registry.register_secret("S", secret)
        masking_filter = SecretMaskingFilter(registry, max_message_size=50)
        record = logging.LogRecord(
            "test",
            logging.INFO,
            "f.py",
            1,
            "x" * 45 + secret + "y" * 100,
            None,
            None,
        )
        masking_filter.filter(record)
        for length in range(4, len(secret) + 1):
            assert secret[:length] not in record.msg

    def test_marker_survives_when_secret_is_within_truncation_window(self, registry):
        secret = "supersecretvalue1234"
        registry.register_secret("S", secret)
        masking_filter = SecretMaskingFilter(registry, max_message_size=50)
        record = logging.LogRecord(
            "test",
            logging.INFO,
            "f.py",
            1,
            "x" * 20 + secret + "y" * 100,
            None,
            None,
        )
        masking_filter.filter(record)
        assert secret not in record.msg
        assert "***REDACTED:S***" in record.msg


class TestStreamWrapperFailClosed:
    def test_write_failure_emits_marker_not_original(self, registry):
        broken_filter = Mock()
        broken_filter.mask_text.side_effect = RuntimeError("boom")
        sink = StringIO()
        wrapper = StreamMaskingWrapper(sink, broken_filter)
        wrapper.write("raw somesecret123 text")
        assert "somesecret123" not in sink.getvalue()
        assert MASKING_ERROR_MESSAGE in sink.getvalue()
