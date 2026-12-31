#!/usr/bin/env python3
"""Check vendored schema bytes, source links, and commit metadata against a local clone."""

from __future__ import annotations

import argparse
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

import yaml

from generate import REPO, ROOT, mapping, sequence, string


def canonical_repository(remote: str) -> str:
    match = re.fullmatch(r'(?:git@github\.com:|ssh://git@github\.com/|https://github\.com/)([^/]+/[^/]+?)(?:\.git)?/?', remote)
    return f'https://github.com/{match[1]}' if match else remote.removesuffix('.git')


def verify(standard: str, upstream: Path, related: list[Path] | None = None) -> None:
    config = mapping(yaml.safe_load((ROOT / 'versions' / f'{standard}.yaml').read_text()))

    clones = {canonical_repository(string(config['repository'])): upstream}
    for clone in related or []:
        remote = subprocess.check_output(['git', '-C', str(clone), 'config', '--get', 'remote.origin.url']).decode().strip()
        clones[canonical_repository(remote)] = clone

    def git(*args: str, repository: str | None = None) -> bytes:
        clone = clones[canonical_repository(repository or string(config['repository']))]
        return subprocess.check_output(['git', '-C', str(clone), *args])

    def owning_repository(sha: str) -> str:
        # Look up a commit no link cites instead of assuming the primary clone. A SHA names one
        # object, so a commit shared through imported history may appear in several clones.
        owners = [repo for repo, clone in clones.items()
                  if subprocess.run(['git', '-C', str(clone), 'cat-file', '-e', f'{sha}^{{commit}}'],
                                    capture_output=True).returncode == 0]
        if not owners:
            raise ValueError(f'Commit {sha} is in none of the clones')
        return owners[0]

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
    count = 0
    commit_repositories: dict[str, str] = {}
    repositories = [string(config['repository'])] + [string(repo) for repo in sequence(config.get('other_repositories', []))]
    for repository in repositories:
        if canonical_repository(repository) not in clones:
            raise ValueError(f'Missing read-only clone for {repository}; pass --related-upstream')
        urls = sorted(set(re.findall(re.escape(repository) + r'/(?:blob|tree|commit)/[^\s)\]<>]+', text)))
        for url in urls:
            clean_url = urlsplit(url)._replace(query='', fragment='').geturl()
            _, ref, *rest = clean_url.removeprefix(repository + '/').split('/')
            path = unquote('/'.join(rest))
            target = f'{ref}:{path}' if path else f'{ref}^{{commit}}'
            git('cat-file', '-e', target, repository=repository)
            commit_repositories[ref] = repository
            anchor = re.search(r'#L(\d+)(?:-L(\d+))?$', url)
            if path and anchor:
                length = len(git('cat-file', 'blob', f'{ref}:{path}', repository=repository).splitlines())
                start, end = int(anchor[1]), int(anchor[2] or anchor[1])
                if not 1 <= start <= end <= length:
                    raise ValueError(f'Spec line anchor outside file: {url}')
        count += len(urls)
    print(f'PASS {count} upstream commit/tag/path links: git cat-file -e succeeded; line anchors in range')

    for sha, item in metadata.items():
        # cat-file reads only the object. git show can request absent blobs from a
        # partial clone even for metadata-only output. Never fetch during checks.
        repository = commit_repositories.get(sha) or owning_repository(sha)
        raw = git('cat-file', 'commit', sha, repository=repository).decode()
        match = re.search(r'^committer .* (\d+) ([+-]\d{4})$', raw, re.MULTILINE)
        if match is None:
            raise ValueError(f'Missing committer timestamp: {sha}')
        stamp, offset = match.groups()
        minutes = int(offset[1:3]) * 60 + int(offset[3:])
        zone = timezone(timedelta(minutes=minutes if offset[0] == '+' else -minutes))
        date = datetime.fromtimestamp(int(stamp), zone).date().isoformat()
        subject = raw.split('\n\n', 1)[1].split('\n', 1)[0]
        if mapping(item) != {'date': date, 'subject': subject}:
            raise ValueError(f'Commit metadata differs: {sha}')
    print(f'PASS {len(metadata)} commit dates and subjects: identical to upstream committer metadata')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--standard', default='ossie')
    parser.add_argument('--upstream', required=True, type=Path, help='Read-only upstream Git checkout')
    parser.add_argument('--related-upstream', action='append', type=Path, default=[], help='Additional read-only clone (repeat for multiple historical homes)')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]*', args.standard):
        parser.error('--standard must be a lowercase name')
    verify(args.standard, args.upstream, args.related_upstream)


if __name__ == '__main__':
    main()
