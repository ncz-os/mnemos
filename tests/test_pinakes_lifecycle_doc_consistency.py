"""Internal links in the PINAKES lifecycle design set stay resolvable."""

import re
import unicodedata
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DOCS = (
    "docs/design/PINAKES_LIFECYCLE.md",
    "docs/design/COMPILED_RECORD_AUDIT.md",
    "docs/design/MORPHEUS_SCHEDULED_RUNS.md",
    "docs/design/COMPILED_RETRIEVAL_EVAL.md",
    "docs/PINAKES.md",
)
LINK_RE = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
HEADING_RE = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$", re.MULTILINE)
SECTION_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)#]+)(?:#[^)]*)?\)\s+§{1,2}\s*([\d,–-]+(?:\s+and\s+\d+)?)")


def _heading_slug(heading: str) -> str:
    heading = unicodedata.normalize("NFKD", heading).lower()
    heading = "".join(char for char in heading if not unicodedata.combining(char))
    heading = re.sub(r"[^\w\- ]", "", heading)
    return re.sub(r"\s+", "-", heading.strip())


def test_lifecycle_design_internal_links_resolve():
    for relative in DOCS:
        source = ROOT / relative
        assert source.is_file(), f"missing design document: {relative}"
        text = source.read_text(encoding="utf-8")
        for path_part, section_numbers in SECTION_LINK_RE.findall(text):
            target = (source.parent / path_part).resolve()
            target_text = target.read_text(encoding="utf-8")
            for section_number in re.findall(r"\d+", section_numbers):
                section = re.compile(rf"^##\s+{section_number}(?:\.|\s)", re.MULTILINE)
                assert section.search(target_text), (
                    f"{relative}: missing section {section_number} in {target.relative_to(ROOT)}"
                )
        for destination in LINK_RE.findall(text):
            if destination.startswith(("http://", "https://", "mailto:")):
                continue
            path_part, _, fragment = destination.partition("#")
            target = (source.parent / path_part).resolve() if path_part else source
            assert target.is_file(), f"{relative}: missing link target {destination}"
            if fragment:
                target_text = target.read_text(encoding="utf-8")
                target_headings = {_heading_slug(value) for value in HEADING_RE.findall(target_text)}
                assert fragment.lower() in target_headings, (
                    f"{relative}: missing heading #{fragment} in {target.relative_to(ROOT)}"
                )
