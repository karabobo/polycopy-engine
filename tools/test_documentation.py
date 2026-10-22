"""Offline documentation contract; no network or production access."""
import re
import subprocess
import unittest
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
INDEX = ROOT / 'docs' / 'README.md'
KINDS = {'rules', 'navigation', 'reference', 'procedure', 'status', 'evidence', 'research', 'decision', 'note'}
STATES = {'current', 'review-required', 'deprecated', 'historical'}


def inventory():
    if not INDEX.is_file():
        raise AssertionError('docs/README.md must register document roles, lifecycle and successors')
    result = {}
    for line in INDEX.read_text().splitlines():
        if not line.startswith('| ['):
            continue
        cells = [cell.strip() for cell in line.strip('|').split('|')]
        match = re.fullmatch(r'\[([^]]+)\]\(([^)]+)\)', cells[0])
        if not match or len(cells) != 4:
            raise AssertionError(f'invalid inventory row: {line}')
        path = (INDEX.parent / unquote(match[2])).resolve()
        if not path.is_relative_to(ROOT):
            raise AssertionError('inventory target must stay inside the repository')
        key = path.relative_to(ROOT).as_posix()
        if key in result:
            raise AssertionError(f'duplicate inventory target: {key}')
        if cells[1] not in KINDS or cells[2] not in STATES:
            raise AssertionError(f'invalid kind/state for {key}')
        if not cells[3]:
            raise AssertionError(f'missing scope or successor for {key}')
        result[key] = (cells[1], cells[2], cells[3])
    return result


class DocumentationContract(unittest.TestCase):
    def test_every_versioned_markdown_has_one_inventory_entry(self):
        entries = inventory()
        paths = subprocess.check_output(
            ['git', 'ls-files', '-z'], cwd=ROOT
        ).decode().split('\0')
        expected = {p for p in paths if p.endswith('.md') and not p.startswith('vendor/')}
        self.assertEqual(expected, set(entries),
                         'register new documents; remove deleted entries in the same change')

    def test_current_document_links_resolve_locally(self):
        for name, (_, state, _) in inventory().items():
            if state != 'current':
                continue
            path = ROOT / name
            text = re.sub(r'```.*?```', '', path.read_text(), flags=re.S)
            for target in re.findall(r'!?\[[^\]]*\]\(([^)]+)\)', text):
                target = target.strip('<>')
                parsed = urlsplit(target)
                if parsed.scheme or parsed.netloc or not parsed.path:
                    continue
                destination = (path.parent / unquote(parsed.path)).resolve()
                with self.subTest(document=name, target=target):
                    self.assertTrue(destination.is_relative_to(ROOT), 'local link escapes repository')
                    self.assertTrue(destination.exists(), 'broken local document link')

    def test_deprecated_documents_are_short_redirects(self):
        for name, (_, state, _) in inventory().items():
            if state != 'deprecated':
                continue
            lines = [line for line in (ROOT / name).read_text().splitlines() if line.strip()]
            with self.subTest(document=name):
                self.assertLessEqual(len(lines), 10, 'move useful knowledge before retiring the old page')
                self.assertRegex('\n'.join(lines), r'\[[^]]+\]\([^)]+\)', 'provide a successor link')


if __name__ == '__main__':
    unittest.main()
