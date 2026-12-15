#!/usr/bin/env python3
"""
Send failed test results to PostHog for CI metrics tracking.

This script parses JUnit XML files to extract failed tests and sends
individual failure events to PostHog for analysis and monitoring.

Exit Codes:
    0: Success (events sent or no failures found or graceful skip)
"""

import argparse
import json
import sys
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional
from dataclasses import dataclass


@dataclass
class FailedTest:
    """Represents a failed test with its details."""
    name: str
    test_type: str
    error_message: Optional[str] = None
    custom_properties: Optional[Dict[str, Any]] = None


@dataclass
class PostHogConfig:
    """Configuration for PostHog API."""
    api_key: str
    host: str
    timeout: int = 10


def _testcase_custom_properties(testcase: ET.Element) -> Optional[Dict[str, Any]]:
    """Collect ``<properties>/<property>`` from a JUnit testcase."""
    properties: Dict[str, Any] = {}
    for prop in testcase.findall("properties/property"):
        name = prop.get("name")
        if not name:
            continue
        value = prop.get("value", "")
        try:
            properties[name] = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            properties[name] = value
    return properties or None


def _detect_junit_subtype(xml_file: Path) -> str:
    """
    Distinguish between Playwright and Pytest JUnit XML by content.

    Playwright's JUnit reporter sets testsuite.name to the spec file path
    (e.g. "tests/e2e/domains/domains.spec.ts"), which is reliable for detection.
    """
    try:
        tree = ET.parse(xml_file)
        root = tree.getroot()
        for ts in root.iter('testsuite'):
            name = ts.get('name', '')
            if '.spec.ts' in name or '.spec.js' in name or '.spec.tsx' in name:
                return 'playwright'
        return 'pytest'
    except Exception:
        return 'pytest'


def detect_xml_type(xml_file: Path) -> str:
    """
    Detect the type of JUnit XML file.

    Returns: 'playwright', 'pytest', 'java', or 'unknown'
    """
    filename = xml_file.name

    # Check filename patterns
    if filename.startswith('TEST-') and filename.endswith('.xml'):
        return 'java'
    elif filename.startswith('junit') and filename.endswith('.xml'):
        # Both Playwright (junit.xml) and Pytest (junit.*.xml) match this pattern.
        # Peek at content to tell them apart.
        return _detect_junit_subtype(xml_file)

    return 'unknown'


def parse_playwright_failures(xml_file: Path) -> List[FailedTest]:
    """
    Parse Playwright JUnit XML to extract failed tests.

    Playwright sets testsuite.name to the spec file path and testcase.classname
    to the describe-block title, so identifiers are formatted as:
    "spec/file.spec.ts > Describe Block > test name"
    """
    failed_tests = []

    try:
        tree = ET.parse(xml_file)
        root = tree.getroot()

        for testsuite in root.iter('testsuite'):
            spec_file = testsuite.get('name', '')

            for testcase in testsuite.findall('testcase'):
                failure = testcase.find('failure')
                error = testcase.find('error')

                if failure is None and error is None:
                    continue

                classname = testcase.get('classname', '')
                test_name = testcase.get('name', '')

                parts = [p for p in [spec_file, classname, test_name] if p]
                test_identifier = (' > '.join(parts) if parts else spec_file)[:200]

                error_msg = None
                if failure is not None:
                    error_msg = failure.get('message', failure.text or '')
                elif error is not None:
                    error_msg = error.get('message', error.text or '')

                failed_tests.append(FailedTest(
                    name=test_identifier,
                    test_type='playwright',
                    error_message=error_msg[:200] if error_msg else None,
                    custom_properties=_testcase_custom_properties(testcase),
                ))

    except ET.ParseError as e:
        print(f"⚠️ Failed to parse {xml_file}: {e}", file=sys.stderr)
    except Exception as e:
        print(f"⚠️ Error processing {xml_file}: {e}", file=sys.stderr)

    return failed_tests


def parse_pytest_failures(xml_file: Path) -> List[FailedTest]:
    """
    Parse pytest JUnit XML to extract failed tests.

    Pytest reports individual test cases with classname in dot notation.
    """
    failed_tests = []

    try:
        tree = ET.parse(xml_file)
        root = tree.getroot()

        for testcase in root.findall('.//testcase'):
            failure = testcase.find('failure')
            error = testcase.find('error')

            if failure is not None or error is not None:
                classname = testcase.get('classname', '')
                testname = testcase.get('name', '')

                if not classname:
                    continue

                # Convert classname from dotted format to file path
                # Example: tests.e2e.structured_properties.test_structured_properties
                #       -> tests/structured_properties/test_structured_properties.py
                module_path = classname.replace('.', '/') + '.py'

                # Format as pytest convention: module::test_name
                test_identifier = f"{module_path}::{testname}" if testname else module_path

                # Get error message
                error_msg = None
                if failure is not None:
                    error_msg = failure.get('message', failure.text or '')
                elif error is not None:
                    error_msg = error.get('message', error.text or '')

                failed_tests.append(FailedTest(
                    name=test_identifier,
                    test_type='pytest',
                    error_message=error_msg[:200] if error_msg else None,
                    custom_properties=_testcase_custom_properties(testcase),
                ))

    except ET.ParseError as e:
        print(f"⚠️ Failed to parse {xml_file}: {e}", file=sys.stderr)
    except Exception as e:
        print(f"⚠️ Error processing {xml_file}: {e}", file=sys.stderr)

    return failed_tests


def parse_java_failures(xml_file: Path) -> List[FailedTest]:
    """
    Parse Java/Gradle JUnit XML to extract failed tests.

    Standard JUnit format with classname as fully-qualified class names.
    """
    failed_tests = []

    try:
        tree = ET.parse(xml_file)
        root = tree.getroot()

        for testcase in root.findall('.//testcase'):
            failure = testcase.find('failure')
            error = testcase.find('error')

            if failure is not None or error is not None:
                classname = testcase.get('classname', '')
                testname = testcase.get('name', '')

                if not classname:
                    continue

                # Format as ClassName.methodName
                test_identifier = f"{classname}.{testname}" if testname else classname

                # Get error message
                error_msg = None
                if failure is not None:
                    error_msg = failure.get('message', failure.text or '')
                elif error is not None:
                    error_msg = error.get('message', error.text or '')

                failed_tests.append(FailedTest(
                    name=test_identifier,
                    test_type='java',
                    error_message=error_msg[:200] if error_msg else None,
                    custom_properties=_testcase_custom_properties(testcase),
                ))

    except ET.ParseError as e:
        print(f"⚠️ Failed to parse {xml_file}: {e}", file=sys.stderr)
    except Exception as e:
        print(f"⚠️ Error processing {xml_file}: {e}", file=sys.stderr)

    return failed_tests


def parse_all_failures(input_dir: Path) -> List[FailedTest]:
    """
    Parse all JUnit XML files in directory and extract failed tests.

    Args:
        input_dir: Directory containing test result XML files

    Returns:
        List of FailedTest objects
    """
    all_failures = []
    xml_files = list(input_dir.rglob('*.xml'))

    if not xml_files:
        print("ℹ️ No XML files found in directory")
        return all_failures

    print(f"Found {len(xml_files)} XML file(s) to parse")

    for xml_file in xml_files:
        xml_type = detect_xml_type(xml_file)

        if xml_type == 'playwright':
            failures = parse_playwright_failures(xml_file)
        elif xml_type == 'pytest':
            failures = parse_pytest_failures(xml_file)
        elif xml_type == 'java':
            failures = parse_java_failures(xml_file)
        else:
            # Try all parsers for unknown types
            failures = (
                parse_pytest_failures(xml_file) or
                parse_java_failures(xml_file)
            )

        all_failures.extend(failures)

    return all_failures


def capture_event(
    config: PostHogConfig,
    event: str,
    properties: Dict[str, Any],
    distinct_id: str,
) -> bool:
    """
    Send one event to PostHog's capture endpoint.

    Returns:
        True if PostHog accepted the event, False otherwise (never raises)
    """
    try:
        payload = {
            "api_key": config.api_key,
            "event": event,
            "properties": properties,
            "distinct_id": distinct_id,
        }
        request = urllib.request.Request(
            f"{config.host.rstrip('/')}/capture/",
            data=json.dumps(payload).encode('utf-8'),
            headers={'Content-Type': 'application/json'}
        )
        with urllib.request.urlopen(request, timeout=config.timeout) as response:
            status_code = response.getcode()
            if status_code == 200:
                return True
            print(f"⚠️ PostHog returned HTTP {status_code} for {event}", file=sys.stderr)
            return False

    except urllib.error.HTTPError as e:
        print(f"⚠️ HTTP error sending {event}: {e.code} {e.reason}", file=sys.stderr)
        return False
    except urllib.error.URLError as e:
        print(f"⚠️ Network error sending {event}: {e.reason}", file=sys.stderr)
        return False
    except Exception as e:
        print(f"⚠️ Unexpected error sending {event}: {e}", file=sys.stderr)
        return False


def send_posthog_event(
    config: PostHogConfig,
    test: FailedTest,
    metadata: Dict[str, Any]
) -> bool:
    """
    Send a single test failure event to PostHog.

    Args:
        config: PostHog configuration
        test: Failed test details
        metadata: Workflow metadata (repository, branch, run_id, etc.)

    Returns:
        True if event sent successfully, False otherwise
    """
    properties = {
        "test_name": test.name,
        "test_type": test.test_type,
        **metadata
    }
    if test.custom_properties:
        properties["custom_properties"] = test.custom_properties

    sent = capture_event(
        config,
        "ci-test-failure",
        properties,
        f"github-actions-{metadata.get('github_repository', 'unknown')}",
    )
    if sent:
        print(f"✅ Sent event for {test.test_type} test: {test.name}")
    else:
        print(f"⚠️ Event not sent for test: {test.name}", file=sys.stderr)
    return sent


def process_and_send_failures(
    input_dir: Path,
    config: PostHogConfig,
    workflow_metadata: Dict[str, Any]
) -> None:
    """
    Parse XML files and send events for each failure.

    Args:
        input_dir: Directory containing test result XML files
        config: PostHog configuration
        workflow_metadata: Workflow metadata to include in events
    """
    print(f"Parsing test results from: {input_dir}")

    # Parse all XML files
    failed_tests = parse_all_failures(input_dir)

    if not failed_tests:
        print("ℹ️ No test failures found")
        return

    print(f"\nFound {len(failed_tests)} failed test(s)")

    # Group by type for summary
    by_type = {}
    for test in failed_tests:
        by_type.setdefault(test.test_type, []).append(test)

    for test_type, tests in by_type.items():
        print(f"  - {test_type}: {len(tests)} failure(s)")

    # Send events for each failed test
    success_count = 0
    failure_count = 0

    print("\nSending events to PostHog:")
    for test in failed_tests:
        if send_posthog_event(config, test, workflow_metadata):
            success_count += 1
        else:
            failure_count += 1

    print(f"\n📊 Summary: {success_count} events sent, {failure_count} failed")

    if failure_count > 0:
        print(f"⚠️ Warning: {failure_count} events failed to send", file=sys.stderr)


def build_workflow_metadata(args: argparse.Namespace) -> Dict[str, Any]:
    """
    Build workflow metadata dictionary from command line arguments.

    Args:
        args: Parsed command line arguments

    Returns:
        Dictionary of workflow metadata
    """
    metadata: Dict[str, Any] = {
        "github_repository": args.repository,
        "workflow_name": args.workflow_name,
        "head_branch": args.branch,
        "run_id": args.run_id,
        # Empty outside the E2E Tests lanes, so every event carries the property.
        "lane": args.lane,
    }

    # Add optional fields if provided
    if args.run_attempt:
        metadata["run_attempt"] = args.run_attempt

    # docker-unified matrix context
    if args.batch is not None:
        metadata["batch"] = args.batch
    if args.batch_label:
        metadata["batch_label"] = args.batch_label
    if args.batch_count is not None:
        metadata["batch_count"] = args.batch_count
    if args.test_strategy:
        metadata["test_strategy"] = args.test_strategy

    # build-and-test matrix context
    if args.command:
        metadata["command"] = args.command
    if args.timezone:
        metadata["timezone"] = args.timezone

    # docker-unified pytest smart test selection context
    if args.smart_mode:
        metadata["smart_mode"] = args.smart_mode
    if args.smart_selection:
        metadata["smart_selection"] = args.smart_selection
    if args.smart_confidence:
        metadata["smart_confidence"] = args.smart_confidence

    return metadata


def main() -> None:
    """Main entry point for the script."""
    parser = argparse.ArgumentParser(
        description='Send failed test results to PostHog for CI metrics',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exit codes:
  0 - Success (events sent or no failures found)

Examples:
  # metadata-io workflow
  python3 send_failed_tests_to_posthog.py \\
    --input-dir ./test-results \\
    --posthog-api-key $POSTHOG_API_KEY \\
    --repository datahub-project/datahub \\
    --workflow-name "metadata-io" \\
    --branch main \\
    --run-id 12345

  # docker-unified workflow with matrix
  python3 send_failed_tests_to_posthog.py \\
    --input-dir ./test-results \\
    --posthog-api-key $POSTHOG_API_KEY \\
    --repository datahub-project/datahub \\
    --workflow-name "Docker Build, Scan, Test" \\
    --branch main \\
    --run-id 12345 \\
    --batch 0 \\
    --batch-count 8 \\
    --test-strategy pytests
        """
    )

    # Required arguments
    parser.add_argument(
        '--input-dir',
        required=True,
        type=Path,
        help='Directory containing test result XML files (searched recursively)'
    )
    parser.add_argument(
        '--posthog-api-key',
        required=True,
        help='PostHog API key'
    )
    parser.add_argument(
        '--repository',
        required=True,
        help='GitHub repository (org/repo)'
    )
    parser.add_argument(
        '--workflow-name',
        required=True,
        help='GitHub workflow name'
    )
    parser.add_argument(
        '--branch',
        required=True,
        help='Git branch name'
    )
    parser.add_argument(
        '--run-id',
        required=True,
        help='GitHub workflow run ID'
    )

    # Optional arguments
    parser.add_argument(
        '--posthog-host',
        default='https://app.posthog.com',
        help='PostHog host URL (default: https://app.posthog.com)'
    )
    parser.add_argument(
        '--run-attempt',
        help='GitHub workflow run attempt number'
    )
    parser.add_argument(
        '--batch',
        type=int,
        help='Batch number (for docker-unified matrix)'
    )
    parser.add_argument(
        '--batch-label',
        help='Human-readable batch identifier (e.g. profile-architecture)'
    )
    parser.add_argument(
        '--batch-count',
        type=int,
        help='Total batch count (for docker-unified matrix)'
    )
    parser.add_argument(
        '--test-strategy',
        help='Test strategy: pytests (for docker-unified matrix)'
    )
    parser.add_argument(
        '--command',
        help='Build command (for build-and-test matrix)'
    )
    parser.add_argument(
        '--timezone',
        help='Timezone (for build-and-test matrix)'
    )
    parser.add_argument(
        '--lane',
        default='',
        help='E2E Tests lane the run belongs to: docker or docker-free (empty outside a lane)'
    )
    parser.add_argument(
        '--smart-mode',
        help='Smart test selection mode: off, shadow or active (docker-unified pytest)'
    )
    parser.add_argument(
        '--smart-selection',
        help='Smart selection the run planned: smart, plumbing, canary or p0 (docker-unified pytest)'
    )
    parser.add_argument(
        '--smart-confidence',
        help='Smart-testing classifier confidence (docker-unified pytest)'
    )

    args = parser.parse_args()

    try:
        # Validate input directory exists
        if not args.input_dir.exists():
            print(f"ℹ️ Input directory does not exist: {args.input_dir}")
            print("No test results to process")
            sys.exit(0)

        if not args.input_dir.is_dir():
            print(f"⚠️ Input path is not a directory: {args.input_dir}", file=sys.stderr)
            sys.exit(0)  # Exit 0 to not block workflow

        # Build PostHog configuration
        config = PostHogConfig(
            api_key=args.posthog_api_key,
            host=args.posthog_host
        )

        # Build workflow metadata
        metadata = build_workflow_metadata(args)

        print(f"Workflow: {args.workflow_name}")
        print(f"Branch: {args.branch}")
        print(f"Run ID: {args.run_id}")
        if args.batch is not None:
            batch_desc = (
                f"{args.batch_label} ({args.batch}/{args.batch_count})"
                if args.batch_label
                else f"{args.batch}/{args.batch_count}"
            )
            print(f"Batch: {batch_desc} ({args.test_strategy})")
        print()

        # Process and send failures
        process_and_send_failures(args.input_dir, config, metadata)

        # Always exit 0 (graceful degradation)
        sys.exit(0)

    except KeyboardInterrupt:
        print("\n⚠️ Interrupted by user", file=sys.stderr)
        sys.exit(0)
    except Exception as e:
        print(f"⚠️ Error: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc(file=sys.stderr)
        # Exit 0 to not block workflow
        sys.exit(0)


if __name__ == '__main__':
    main()
