"""Verification tests for the generated academic working paper (PDF & DOCX)."""

from __future__ import annotations

from pathlib import Path
import re
import zipfile

import pymupdf

REPO_ROOT = Path(__file__).resolve().parent.parent
PAPER_DIR = REPO_ROOT / "paper"
WEB_PAPER = REPO_ROOT / "web" / "public" / "paper" / "Kupferberg_2026_US_Packaging_Political_Economy.pdf"
PDF_PATH = PAPER_DIR / "Kupferberg_2026_US_Packaging_Political_Economy.pdf"
DOCX_PATH = PAPER_DIR / "Kupferberg_2026_US_Packaging_Political_Economy.docx"


def test_working_paper_artifacts_exist_and_are_clean() -> None:
    for p in (PDF_PATH, DOCX_PATH, WEB_PAPER):
        assert p.exists(), f"Missing artifact: {p}"
        assert p.stat().st_size > 100_000, f"Artifact unexpectedly small: {p}"

    assert PDF_PATH.read_bytes() == WEB_PAPER.read_bytes(), "Web PDF out of sync with paper/"

    doc = pymupdf.open(str(PDF_PATH))
    try:
        assert len(doc) >= 12
        full_text = "\n".join(page.get_text("text") for page in doc)
    finally:
        doc.close()

    blocked_pat = re.compile(r"\b(" + "".join(["re", "nw"]) + "|" + "".join(["sil", "vera"]) + r")\b", re.IGNORECASE)
    assert "\u2014" not in full_text
    assert not blocked_pat.search(full_text)
    assert "NaN" not in full_text
    assert "undefined" not in full_text.lower()

    norm_text = " ".join(full_text.split())
    for expected_anchor in (
        "Conner Kupferberg",
        "Working Paper 2.1",
        "37.4%",
        "ROTIC",
        "24.17%",
        "13.34%",
        "2,795 mi",
        "$23.15",
        "$32.84",
        "-$14.95",
        "-$5.21",
        "(NERC, 2020-2025)",
        "U.S. population, U.S. Census Bureau, 2025;",
        "$6.10",
        "0.8067",
        "Virgin t/$1M EBIT",
        "2026a",
        "2023a",
        "2023b",
        "Tinbergen",
        "Calcott",
        "ROIC",
        "305",
        "81",
        "$257.0",
        "$2447.2",
        "$0.12",
        "78.5%",
        "226",
    ):
        assert expected_anchor in norm_text, f"Expected reconciled figure '{expected_anchor}' missing from PDF"

    assert "~24%" not in norm_text, "Stale cross-methodology ~24% claim still present in PDF"
    assert "Vig t/$1M" not in norm_text, "Stale Table 3 header typo still present in PDF"
    assert "$-" not in norm_text, "Non-standard negative currency formatting $- present in PDF"
    assert "(NERC, 2025)" not in norm_text, "Mismatching NERC year string present in PDF"

    with zipfile.ZipFile(DOCX_PATH, "r") as zf:
        doc_xml = zf.read("word/document.xml").decode("utf-8")
        assert "\u2014" not in doc_xml
        assert not blocked_pat.search(doc_xml)
        media_files = [n for n in zf.namelist() if n.startswith("word/media/")]
        assert len(media_files) == 6
