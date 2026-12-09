"""Regression checks for pinned commits and upstream link targets."""

from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

import yaml

import verify_upstream
from generate import Json


class UpstreamVerificationTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / 'versions').mkdir()
        self.sha = 'a' * 40
        self.repository = 'https://github.com/example/standard'
        self.config: dict[str, Json] = {
            'repository': self.repository,
            'page': 'page.md',
            'upstream_commit': self.sha,
            'versions': [{'commits': [self.sha], 'changes': [{'commit': self.sha}]}],
            'snapshots': [{'commit': self.sha, 'upstream_path': 'schema.json', 'file': 'schema.json'}],
            'commit_metadata': {self.sha: {'date': '2026-12-07', 'subject': 'Add schema'}},
        }
        (self.root / 'schema.json').write_bytes(b'{}')
        (self.root / 'page.md').write_text('')
        (self.root / 'README.md').write_text('')
        self.enterContext(patch.object(verify_upstream, 'ROOT', self.root))
        self.enterContext(patch.object(verify_upstream, 'REPO', self.root))

    def write_config(self) -> None:
        (self.root / 'versions/test.yaml').write_text(yaml.safe_dump(self.config))

    def test_related_clones_match_ssh_and_https_remotes(self) -> None:
        repository = 'https://github.com/example/related'
        related = self.root / 'related'
        self.config['other_repositories'] = [repository]
        (self.root / 'page.md').write_text(f'{repository}/blob/{self.sha}/SPEC.md')
        self.write_config()
        for prefix in ('git@github.com:', 'ssh://git@github.com/', 'https://github.com/'):
            for suffix in ('', '.git'):
                remote = f'{prefix}example/related{suffix}'
                with (
                    self.subTest(remote=remote),
                    patch.object(verify_upstream.subprocess, 'check_output', side_effect=[
                        remote.encode(), b'{}', b'',
                        b'tree 0\ncommitter Example <e@example.com> 1796644800 +0000\n\nAdd schema\n',
                    ]) as git,
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    verify_upstream.verify('test', self.root, [related])
                self.assertIn(call(['git', '-C', str(related), 'cat-file', '-e', f'{self.sha}:SPEC.md']), git.call_args_list)

    def test_links_strip_queries_and_fragments_before_parsing_targets(self) -> None:
        (self.root / 'page.md').write_text('\n'.join([
            f'{self.repository}/commit/{self.sha}#diff-123',
            f'{self.repository}/commit/{self.sha}?view=parallel#diff-456',
            f'{self.repository}/blob/{self.sha}/docs/spec%20name.md?raw=1#section',
            f'{self.repository}/tree/v1/docs?view=tree#section',
        ]))
        self.write_config()
        with (
            patch.object(verify_upstream.subprocess, 'check_output', side_effect=[
                b'{}', b'', b'', b'', b'', b'tree 0\ncommitter Example <e@example.com> 1796644800 +0000\n\nAdd schema\n',
            ]) as git,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            verify_upstream.verify('test', self.root)
        self.assertEqual(git.call_args_list, [
            call(['git', '-C', str(self.root), 'show', f'{self.sha}:schema.json']),
            call(['git', '-C', str(self.root), 'cat-file', '-e', f'{self.sha}:docs/spec name.md']),
            call(['git', '-C', str(self.root), 'cat-file', '-e', f'{self.sha}^{{commit}}']),
            call(['git', '-C', str(self.root), 'cat-file', '-e', f'{self.sha}^{{commit}}']),
            call(['git', '-C', str(self.root), 'cat-file', '-e', 'v1:docs']),
            call(['git', '-C', str(self.root), 'cat-file', 'commit', self.sha]),
        ])

    def test_invalid_pinned_commits_fail_before_running_git(self) -> None:
        for invalid in ['a' * 7, 'A' * 40, 'g' * 40, 'HEAD']:
            for location in ['upstream_commit', 'snapshot', 'version', 'change', 'metadata']:
                with self.subTest(commit=invalid, location=location):
                    config = yaml.safe_load(yaml.safe_dump(self.config))
                    if location == 'upstream_commit':
                        config['upstream_commit'] = invalid
                    elif location == 'snapshot':
                        config['snapshots'][0]['commit'] = invalid
                    elif location == 'version':
                        config['versions'][0]['commits'] = [invalid]
                    elif location == 'change':
                        config['versions'][0]['changes'][0]['commit'] = invalid
                    else:
                        config['commit_metadata'] = {invalid: config['commit_metadata'][self.sha]}
                    (self.root / 'versions/test.yaml').write_text(yaml.safe_dump(config))
                    with patch.object(verify_upstream.subprocess, 'check_output') as git:
                        with self.assertRaisesRegex(ValueError, 'Invalid pinned commit'):
                            verify_upstream.verify('test', self.root)
                        git.assert_not_called()



class OwningRepositoryTest(unittest.TestCase):
    def test_metadata_commit_missing_from_every_clone_fails(self) -> None:
        import subprocess as sp

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sp.run(['git', 'init', '-q', str(root / 'clone')], check=True)
            sp.run(['git', '-C', str(root / 'clone'), 'remote', 'add', 'origin', 'https://github.com/example/standard'], check=True)
            (root / 'versions').mkdir()
            (root / 'page.md').write_text('')
            (root / 'README.md').write_text('')
            config = {
                'repository': 'https://github.com/example/standard', 'page': 'page.md',
                'upstream_commit': 'b' * 40, 'versions': [], 'snapshots': [],
                'commit_metadata': {'b' * 40: {'date': '2026-12-07', 'subject': 'x'}},
            }
            (root / 'versions/test.yaml').write_text(yaml.safe_dump(config))
            with (
                patch.object(verify_upstream, 'ROOT', root),
                patch.object(verify_upstream, 'REPO', root),
                contextlib.redirect_stdout(io.StringIO()),
                self.assertRaisesRegex(ValueError, 'in none of the clones'),
            ):
                verify_upstream.verify('test', root / 'clone')


if __name__ == '__main__':
    unittest.main()
