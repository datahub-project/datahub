"""Common arguments identifying a GitHub Actions run."""

import argparse


def add_run_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-id", required=True, help="Workflow run ID")
    parser.add_argument("--attempt", required=True, type=int, help="Run attempt number")
    parser.add_argument("--repo", required=True, help="Repository in owner/repo format")
