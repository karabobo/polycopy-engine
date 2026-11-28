#!/usr/bin/env python3
"""Check the repository's Markdown cross-references without network access.

Fails (exit 1) on:
  * relative Markdown links whose file or #anchor does not exist;
  * `@path` references to repository paths that do not exist;
  * `@path` — “heading” references whose heading text is not in that file.
Reports, without failing, Markdown documents that no other document links to.

Usage: python3 tools/check_docs.py [repo-root]
"""

import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

SKIP_DIRS = {".git", "target", "vendor", "node_modules"}
ENTRY_POINTS = {"README.md", "AGENTS.md", "CLAUDE.md"}

FENCE = re.compile(r"^\s*(```|~~~)")
HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
INLINE_CODE = re.compile(r"`[^`\n]*`")
MD_LINK = re.compile(r"!?\[(?:[^\]\n]|\][^(])*?\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
HEADING_REF = re.compile(r"`@([^`\s]+)`\s*[—–-]\s*“([^”\n]+)”")
PATH_REF = re.compile(r"`@([A-Za-z0-9_.][A-Za-z0-9_./\-]*)`")
SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:")


@dataclass
class Report:
    errors: list = field(default_factory=list)
    orphans: list = field(default_factory=list)


def markdown_files(root):
    found = []
    for path in sorted(root.rglob("*.md")):
        rel = path.relative_to(root)
        if any(part in SKIP_DIRS or part.startswith(".") for part in rel.parts[:-1]):
            continue
        found.append(rel.as_posix())
    return found


def prose_lines(text):
    """Yield (line_number, line) outside fenced code blocks."""
    fenced = None
    for number, line in enumerate(text.splitlines(), 1):
        match = FENCE.match(line)
        if match:
            marker = match.group(1)
            if fenced is None:
                fenced = marker
            elif fenced == marker:
                fenced = None
            continue
        if fenced is None:
            yield number, line


def slug(heading):
    """GitHub-style anchor for a heading's rendered text."""
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    text = text.replace("`", "").strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def headings_of(root, rel, cache):
    if rel not in cache:
        path = root / rel
        if not path.is_file():
            cache[rel] = None
        else:
            texts, anchors, seen = set(), set(), {}
            for _, line in prose_lines(path.read_text(encoding="utf-8")):
                match = HEADING.match(line)
                if not match:
                    continue
                text = match.group(2)
                texts.add(text)
                base = slug(text)
                count = seen.get(base, 0)
                seen[base] = count + 1
                anchors.add(base if count == 0 else f"{base}-{count}")
            cache[rel] = (texts, anchors)
    return cache[rel]


def resolve(root, source, target):
    """Repository-relative POSIX path for a link target, or None if outside."""
    base = (root / source).parent
    try:
        return (base / target).resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return None


def check(root):
    root = Path(root)
    report = Report()
    files = markdown_files(root)
    cache = {}
    inbound = {rel: 0 for rel in files}

    def note_inbound(source, target):
        if target in inbound and target != source:
            inbound[target] += 1

    for source in files:
        text = (root / source).read_text(encoding="utf-8")
        for number, line in prose_lines(text):
            where = f"{source}:{number}"

            for path, title in HEADING_REF.findall(line):
                found = headings_of(root, path, cache)
                if found is None:
                    report.errors.append(f"{where}: `@{path}` does not exist")
                elif title not in found[0]:
                    report.errors.append(f"{where}: `@{path}` has no heading “{title}”")
                note_inbound(source, path)

            for path in PATH_REF.findall(line):
                if "/" not in path and "." not in path:
                    continue
                if not (root / path.rstrip("/")).exists():
                    report.errors.append(f"{where}: `@{path}` does not exist")
                note_inbound(source, path)

            for target in MD_LINK.findall(INLINE_CODE.sub("", line)):
                if SCHEME.match(target):
                    continue
                file_part, _, anchor = target.partition("#")
                rel = resolve(root, source, file_part) if file_part else source
                if rel is None or not (root / rel).exists():
                    report.errors.append(f"{where}: link target {target} does not exist")
                    continue
                note_inbound(source, rel)
                if anchor and rel.endswith(".md"):
                    _, anchors = headings_of(root, rel, cache)
                    if anchor.lower() not in anchors:
                        report.errors.append(f"{where}: link {target} has no matching heading anchor")

    report.orphans = sorted(
        rel for rel, count in inbound.items()
        if count == 0 and rel not in ENTRY_POINTS
    )
    return report


def main(argv):
    root = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parent.parent
    report = check(root)
    for error in report.errors:
        print(f"error: {error}")
    for orphan in report.orphans:
        print(f"warning: no document links to {orphan}")
    print(f"check_docs: {len(markdown_files(root))} files, "
          f"{len(report.errors)} errors, {len(report.orphans)} unlinked")
    return 1 if report.errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
