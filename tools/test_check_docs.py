"""Offline tests for tools/check_docs.py using synthetic repositories."""

import importlib.util
import tempfile
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "check_docs", Path(__file__).resolve().parent / "check_docs.py"
)
check_docs = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(check_docs)


class CheckDocsTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "docs").mkdir()
        (self.root / "src").mkdir()
        (self.root / "src" / "lib.rs").write_text("// synthetic\n", encoding="utf-8")

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, path, text):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def run_check(self):
        return check_docs.check(self.root)

    def test_valid_links_and_references_pass(self):
        self.write("README.md", "# Project\n\nSee [ops](docs/OPS.md#服务器与命令目标) "
                   "and `@docs/OPS.md` — “Backups”, plus `@src/lib.rs`.\n")
        self.write("docs/OPS.md", "# Operations\n\n## 服务器与命令目标\n\n## Backups\n\n"
                   "Back to [top](../README.md#project) and [self](#backups).\n")
        report = self.run_check()
        self.assertEqual(report.errors, [])
        self.assertEqual(report.orphans, [])

    def test_missing_file_and_anchor_fail(self):
        self.write("README.md", "# P\n\n[a](docs/GONE.md) [b](docs/OPS.md#nope)\n")
        self.write("docs/OPS.md", "# Operations\n")
        errors = "\n".join(self.run_check().errors)
        self.assertIn("docs/GONE.md", errors)
        self.assertIn("#nope", errors)

    def test_plain_heading_reference_must_match_a_heading(self):
        self.write("README.md", "# P\n\n`@docs/OPS.md` — “Renamed section”\n")
        self.write("docs/OPS.md", "# Operations\n\n## Backups\n")
        errors = "\n".join(self.run_check().errors)
        self.assertIn("Renamed section", errors)

    def test_heading_reference_may_contain_inline_code(self):
        self.write("README.md", "# P\n\n`@docs/R.md` — “部署 `abc123`（保持停机）— 2026”\n")
        self.write("docs/R.md", "# R\n\n## 部署 `abc123`（保持停机）— 2026\n")
        self.assertEqual(self.run_check().errors, [])

    def test_plain_path_reference_must_exist(self):
        self.write("README.md", "# P\n\nSee `@deploy/missing.sh` and `@src/lib.rs`.\n")
        errors = self.run_check().errors
        self.assertEqual(len(errors), 1)
        self.assertIn("deploy/missing.sh", errors[0])

    def test_fenced_code_is_ignored(self):
        self.write("README.md", "# P\n\n```text\n[x](docs/NOT_A_LINK.md) `@nowhere/file.md`\n```\n")
        self.assertEqual(self.run_check().errors, [])

    def test_external_links_are_not_fetched(self):
        self.write("README.md", "# P\n\n[gh](https://github.com/x/y/pull/1) [m](mailto:a@b.c)\n")
        self.assertEqual(self.run_check().errors, [])

    def test_duplicate_headings_get_numbered_anchors(self):
        self.write("README.md", "# P\n\n[second](docs/D.md#notes-1)\n")
        self.write("docs/D.md", "# D\n\n## Notes\n\n## Notes\n")
        self.assertEqual(self.run_check().errors, [])

    def test_unlinked_document_is_reported_as_orphan_not_error(self):
        self.write("README.md", "# P\n\n[ops](docs/OPS.md)\n")
        self.write("docs/OPS.md", "# Operations\n")
        self.write("docs/LONELY.md", "# Lonely\n")
        report = self.run_check()
        self.assertEqual(report.errors, [])
        self.assertEqual(report.orphans, ["docs/LONELY.md"])

    def test_plain_reference_counts_as_inbound_link(self):
        self.write("README.md", "# P\n\nSee `@docs/AUDIT.md` — “Findings”.\n")
        self.write("docs/AUDIT.md", "# Audit\n\n## Findings\n")
        self.assertEqual(self.run_check().orphans, [])

    def test_vendored_and_build_trees_are_skipped(self):
        self.write("README.md", "# P\n")
        self.write("vendor/sdk/README.md", "[broken](nowhere.md)\n")
        self.write("target/doc/x.md", "[broken](nowhere.md)\n")
        self.assertEqual(self.run_check().errors, [])


if __name__ == "__main__":
    unittest.main()
