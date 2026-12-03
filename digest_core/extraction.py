"""Main-text and PDF extraction with bounded resource use."""

from __future__ import annotations

import io
import re

try:
    import trafilatura
except ImportError:  # pragma: no cover - fallback is exercised in the main script.
    trafilatura = None

try:
    from pypdf import PdfReader
except ImportError:  # pragma: no cover
    PdfReader = None


def extract_main_text(html: str, url: str = "") -> str:
    if not html or trafilatura is None:
        return ""
    try:
        text = trafilatura.extract(
            html,
            url=url or None,
            include_comments=False,
            include_tables=False,
            include_links=False,
            favor_precision=True,
            deduplicate=True,
            output_format="txt",
        )
    except Exception:
        return ""
    return re.sub(r"[ \t]+", " ", text or "").strip()


def extract_pdf_text(data: bytes, *, max_pages: int = 12, max_bytes: int = 20_000_000) -> str:
    if not data or len(data) > max_bytes or PdfReader is None:
        return ""
    try:
        reader = PdfReader(io.BytesIO(data), strict=False)
        pages = []
        for page in reader.pages[:max_pages]:
            text = page.extract_text() or ""
            if text:
                pages.append(text)
        return re.sub(r"[ \t]+", " ", "\n".join(pages)).strip()
    except Exception:
        return ""


def excerpt(text: str, max_chars: int = 500) -> str:
    text = re.sub(r"\s+", " ", text or "").strip()
    if len(text) <= max_chars:
        return text
    boundary = max(text.rfind(". ", 0, max_chars), text.rfind("。", 0, max_chars))
    if boundary >= max_chars // 2:
        return text[: boundary + 1].strip()
    return text[:max_chars].rstrip(" ,;，；") + "..."


# Journal PDFs (Frontiers, Taylor & Francis, Springer) open with an editorial
# masthead: editors, reviewers, correspondence and submission dates. Taking the
# first 500 characters of such a PDF yields that masthead instead of a summary.
_FM_DATE = (
    r"(?:\d{1,2}\s+[A-Z][a-z]{2,8}\.?,?\s+\d{4}"
    r"|[A-Z][a-z]{2,8}\.?\s+\d{1,2},?\s+\d{4}"
    r"|\d{4}[-/.]\d{1,2}[-/.]\d{1,2}"
    r"|\d{1,2}[-/.]\d{1,2}[-/.]\d{4})"
)
# Case-sensitive on purpose: mastheads print these labels in capitals, while
# think-tank covers only carry copyright, DOI and citation lines.
_FRONT_MATTER_LABELS = (
    re.compile(r"\bEDITED BY\b"),
    re.compile(r"\bREVIEWED BY\b"),
    re.compile(r"\bCORRESPONDENCE\b"),
    re.compile(r"\bRECEIVED\s+" + _FM_DATE),
    re.compile(r"\bREVISED\s+" + _FM_DATE),
    re.compile(r"\bACCEPTED\s+" + _FM_DATE),
    re.compile(r"\bTo cite this article\b"),
    re.compile(r"\bPublished online\b"),
    re.compile(r"\bReceived:\s*" + _FM_DATE),
    re.compile(r"\bAccepted:\s*" + _FM_DATE),
    re.compile(r"\bRevised:\s*" + _FM_DATE),
    re.compile(r"\bARTICLE HISTORY\b"),
)
_ABSTRACT_HEADING = re.compile(
    r"\b(?:Abstract|ABSTRACT|Executive Summary|EXECUTIVE SUMMARY)\b[\s:.\-\u2013\u2014]*"
)
_STRUCTURED_ABSTRACT_LABEL = re.compile(
    r"\b(?:Introduction|Background|Objectives?|Purpose|Aims?|Context)\s*:"
)
_ABSTRACT_END = re.compile(r"\b(?:KEYWORDS|Keywords|Key words|KEY WORDS)\b\s*:?")


def looks_like_journal_front_matter(text: str, *, window: int = 1500) -> bool:
    """Return True when the opening of a document is a journal masthead."""
    head = re.sub(r"\s+", " ", text or "").strip()[:window]
    if not head:
        return False
    hits = sum(1 for pattern in _FRONT_MATTER_LABELS if pattern.search(head))
    return hits >= 2


def abstract_after_front_matter(text: str, max_chars: int = 500, *, window: int = 6000) -> str:
    """Return the abstract that follows a journal masthead, or '' if none is found."""
    flat = re.sub(r"\s+", " ", text or "").strip()[:window]
    if not flat:
        return ""
    candidates = []
    heading = _ABSTRACT_HEADING.search(flat)
    if heading:
        # Drop the "Abstract" heading itself.
        candidates.append((heading.start(), heading.end()))
    label = _STRUCTURED_ABSTRACT_LABEL.search(flat)
    if label:
        # Keep "Introduction:" so a structured abstract still reads naturally.
        candidates.append((label.start(), label.start()))
    if not candidates:
        return ""
    _, begin = min(candidates)
    body = flat[begin:]
    end = _ABSTRACT_END.search(body)
    if end:
        body = body[: end.start()]
    body = body.lstrip(" :.-\u2013\u2014").rstrip()
    if len(body) < 80:
        return ""
    return excerpt(body, max_chars)
