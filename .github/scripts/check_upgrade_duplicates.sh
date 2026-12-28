#!/usr/bin/env bash
exec bash "$(dirname "$0")/check_duplicates.sh" upgrade "$@"
