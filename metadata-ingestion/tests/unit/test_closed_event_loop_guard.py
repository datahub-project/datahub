"""Tests for the closed-event-loop guard in tests/conftest.py.

The guard reads and resets private asyncio fields, so a Python release that
renames them would turn it into a silent no-op. These tests catch that.
"""

import pytest

pytest_plugins = ["pytester"]

# Each inner run is a full pytest session. Keep the order fixed, and leave out
# the asyncio plugin, which these tests don't use.
INLINE_ARGS = ("-p", "no:random_order", "-p", "no:asyncio")

CONFTEST = "from tests.conftest import pytest_runtest_teardown  # noqa: F401\n"

TESTS = """
import asyncio
import sys
import warnings

from tests.conftest import _reset_event_loop_on_this_thread


def test_leaks_a_closed_loop():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.close()


def test_closes_a_loop_it_never_set():
    loop = asyncio.new_event_loop()
    loop.run_until_complete(asyncio.sleep(0))
    loop.close()


def test_runs_after_the_leak():
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            loop = asyncio.get_event_loop()
    except RuntimeError:
        # Python 3.14 no longer makes a loop when none is set. Before 3.14 this
        # means the reset left the thread unable to get one.
        assert sys.version_info >= (3, 14)
        return
    assert not loop.is_closed()
    loop.close()
    _reset_event_loop_on_this_thread()
"""


def test_guard_fails_only_the_test_that_leaks(pytester: pytest.Pytester) -> None:
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(TESTS)

    result = pytester.runpytest(*INLINE_ARGS)

    # The leaking test's call passes; the guard fails it at teardown.
    result.assert_outcomes(passed=3, errors=1)
    result.stdout.fnmatch_lines(
        [
            "*ERROR at teardown of test_leaks_a_closed_loop*",
            "*::test_leaks_a_closed_loop left a closed event loop as this thread's"
            " current loop*",
        ]
    )


def test_guard_keeps_a_teardown_error(pytester: pytest.Pytester) -> None:
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(
        """
        import asyncio

        import pytest


        @pytest.fixture
        def leaks_and_breaks():
            yield
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.close()
            raise ValueError("the fixture's own teardown error")


        def test_uses_it(leaks_and_breaks):
            pass
        """
    )

    result = pytester.runpytest(*INLINE_ARGS)

    result.assert_outcomes(passed=1, errors=1)
    result.stdout.fnmatch_lines(["*ValueError: the fixture's own teardown error*"])
    result.stdout.no_fnmatch_line("*left a closed event loop*")
