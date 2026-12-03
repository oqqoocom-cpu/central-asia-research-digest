"""Parse the Academy's paragraph-based policy-brief archive, without HTTP."""

from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup


def policy_brief_cards(html: str | bytes, page_url: str) -> list[dict]:
    soup = BeautifulSoup(html, "lxml")
    container = soup.select_one("article .entry-content")
    if container is None:
        return []

    records = []
    current = None
    section_year = None
    issue_month = None

    def finish():
        if current and current.get("link") and current.get("publication_year"):
            record = dict(current)
            record["abstract"] = " ".join(record.pop("paragraphs"))
            records.append(record)

    for node in container.find_all(["p", "h2", "h3", "h4"], recursive=False):
        text = re.sub(r"\s+", " ", node.get_text(" ", strip=True)).strip()
        year_heading = re.fullmatch(r"(20\d{2})", text)
        issue_date = re.fullmatch(r"No\.\s*\d+\s*,\s*([A-Za-z]+)\s+(20\d{2})", text, re.I)
        if year_heading or issue_date:
            finish()
            current = None
            issue_month = None
            if year_heading:
                section_year = int(year_heading.group(1))
            else:
                section_year = int(issue_date.group(2))
                try:
                    issue_month = datetime.strptime(issue_date.group(1), "%B").month
                except ValueError:
                    pass
            continue

        # Some headings split the issue number across inline formatting tags.
        text = re.sub(
            r"(No\.\s*)(\d[\d\s]*)(?=:)",
            lambda match: match.group(1) + re.sub(r"\s+", "", match.group(2)),
            text,
            flags=re.I,
        )
        heading = re.match(r"^Policy\s+Brief\s+No\.\s*(\d+)\s*:\s*(.+)$", text, re.I)
        if heading:
            finish()
            current = {
                "title": text,
                "issue": int(heading.group(1)),
                "publication_year": section_year,
                "publication_month": issue_month,
                "publication_authors": "",
                "link": "",
                "paragraphs": [],
            }
            issue_month = None
        if current is None:
            continue

        for anchor in node.select("a[href]"):
            link = urljoin(page_url, anchor["href"])
            parsed = urlsplit(link)
            if (
                parsed.scheme == "https"
                and parsed.netloc.lower() == urlsplit(page_url).netloc.lower()
                and parsed.path.lower().endswith(".pdf")
                and parsed.path.lower().startswith(("/upload/file/", "/wp-content/uploads/"))
            ):
                current["link"] = current["link"] or link

        if heading:
            continue
        if re.match(r"^by\s+", text, re.I):
            current["publication_authors"] = re.sub(
                r"\s*\(?\s*Download\s*\)?\s*$", "", re.sub(r"^by\s+", "", text, flags=re.I),
                flags=re.I,
            ).strip(" ()")
        elif len(text) >= 60:
            current["paragraphs"].append(text)

    finish()
    return records
