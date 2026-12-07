#!/usr/bin/env python3
"""Check vendored schema bytes, source links, and commit metadata against a local clone."""

from __future__ import annotations

import argparse
import re
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit

import yaml

from generate import REPO, ROOT, mapping, sequence, string


def verify(standard: str, upstream: Path) -> None:
    config = mapping(yaml.safe_load((ROOT / 'versions' / f'{standard}.yaml').read_text()))

    def git(*args: str) -> bytes:
        return subprocess.check_output(['git', '-C', str(upstream), *args])

    snapshots = sequence(config['snapshots'])
    metadata = mapping(config['commit_metadata'])
    commits = [config['upstream_commit'], *metadata]
    commits.extend(mapping(item)['commit'] for item in snapshots)
    for item in sequence(config['versions']):
        version = mapping(item)
        commits.extend(sequence(version['commits']))
        commits.extend(mapping(change)['commit'] for change in sequence(version['changes']))
    for commit in commits:
        if not isinstance(commit, str) or not re.fullmatch(r'[0-9a-f]{40}', commit):
            raise ValueError(f'Invalid pinned commit {commit!r}: expected 40 lowercase hexadecimal characters')

    for item in snapshots:
        pin = mapping(item)
        original = git('show', f"{pin['commit']}:{pin['upstream_path']}")
        if (ROOT / string(pin['file'])).read_bytes() != original:
            raise ValueError(f"Schema bytes differ: {pin['file']}")
    print(f'PASS {len(snapshots)} vendored schemas: byte-identical to git show at recorded full SHAs')

    paths = [REPO / string(config['page']), ROOT / 'versions' / f'{standard}.yaml', ROOT / 'README.md']
    text = '\n'.join(path.read_text() for path in paths)
    repository = re.escape(string(config['repository']))
    urls = sorted(set(re.findall(repository + r'/(?:blob|tree|commit)/[^\s)]+', text)))
    for url in urls:
        clean_url = urlsplit(url)._replace(query='', fragment='').geturl()
        _, ref, *rest = clean_url.removeprefix(string(config['repository']) + '/').split('/')
        path = unquote('/'.join(rest))
        target = f'{ref}:{path}' if path else f'{ref}^{{commit}}'
        git('cat-file', '-e', target)
    print(f'PASS {len(urls)} upstream commit/tag/path links: git cat-file -e succeeded for every target')

    for sha, item in metadata.items():
        date, subject = git('show', '-s', '--format=%cs%n%s', sha).decode().strip().split('\n', 1)
        if mapping(item) != {'date': date, 'subject': subject}:
            raise ValueError(f'Commit metadata differs: {sha}')
    print(f'PASS {len(metadata)} commit dates and subjects: identical to upstream committer metadata')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--standard', default='ossie')
    parser.add_argument('--upstream', required=True, type=Path, help='Read-only upstream Git checkout')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]*', args.standard):
        parser.error('--standard must be a lowercase name')
    verify(args.standard, args.upstream)


if __name__ == '__main__':
    main()
