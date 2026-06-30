"""Structured description parsing for job postings.

Converts raw HTML (or plain text) into a typed block list for display and analysis.
Also provides domain classification and skills extraction from the parsed structure.
"""

import re
from typing import Any

from bs4 import BeautifulSoup, NavigableString, Tag

# ---------------------------------------------------------------------------
# Block types
# ---------------------------------------------------------------------------
# Each block is a plain dict so it serialises directly to JSONB.
#
#   {"type": "heading",    "level": 2,    "text": "About the role"}
#   {"type": "paragraph",  "text": "We are looking for..."}
#   {"type": "list",       "ordered": false, "items": ["Python", "SQL"]}
#   {"type": "skills_tag", "items": ["Python", "AWS"]}

DescriptionBlock = dict[str, Any]
DescriptionDoc = list[DescriptionBlock]


# ---------------------------------------------------------------------------
# HTML → structured blocks
# ---------------------------------------------------------------------------

_BLOCK_CONTAINERS = {"div", "section", "article", "main", "aside", "header", "footer"}
_INLINE_ELEMENTS = {"strong", "b", "em", "i", "a", "span", "code", "mark"}


def _extract_blocks(el: Tag) -> DescriptionDoc:
    blocks: DescriptionDoc = []

    for child in el.children:
        if isinstance(child, NavigableString):
            text = child.strip()
            if text:
                blocks.append({"type": "paragraph", "text": text})
            continue

        name = child.name
        if not name:
            continue

        if name in ("h1", "h2", "h3", "h4", "h5", "h6"):
            text = child.get_text(separator=" ", strip=True)
            if text:
                blocks.append({"type": "heading", "level": int(name[1]), "text": text})

        elif name == "p":
            text = child.get_text(separator=" ", strip=True)
            if text:
                blocks.append({"type": "paragraph", "text": text})

        elif name == "ul":
            items = [li.get_text(separator=" ", strip=True) for li in child.find_all("li", recursive=False)]
            items = [i for i in items if i]
            if items:
                blocks.append({"type": "list", "ordered": False, "items": items})

        elif name == "ol":
            items = [li.get_text(separator=" ", strip=True) for li in child.find_all("li", recursive=False)]
            items = [i for i in items if i]
            if items:
                blocks.append({"type": "list", "ordered": True, "items": items})

        elif name in _BLOCK_CONTAINERS:
            blocks.extend(_extract_blocks(child))

        elif name in _INLINE_ELEMENTS:
            # Inline element at block level — surface as paragraph
            text = child.get_text(separator=" ", strip=True)
            if text:
                blocks.append({"type": "paragraph", "text": text})

        elif name == "br":
            pass  # Standalone line break — skip

        # Ignore: script, style, img, table, form, input, etc.

    return blocks


def html_to_doc(html: str | None) -> DescriptionDoc:
    """Convert HTML job description to a list of typed blocks."""
    if not html or not html.strip():
        return []

    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style"]):
        tag.decompose()

    root = soup.body if soup.body else soup
    return _extract_blocks(root)


def text_to_doc(text: str | None) -> DescriptionDoc:
    """Fallback: convert plain text to blocks by splitting on blank lines."""
    if not text or not text.strip():
        return []

    blocks: DescriptionDoc = []
    _LIST_BULLET = re.compile(r"^[\-\*\•]\s+")
    _LIST_NUMBERED = re.compile(r"^\d+[\.\)]\s+")

    for para in re.split(r"\n\s*\n", text.strip()):
        lines = [l.strip() for l in para.split("\n") if l.strip()]
        if not lines:
            continue

        is_bullets = all(_LIST_BULLET.match(l) for l in lines)
        is_numbered = all(_LIST_NUMBERED.match(l) for l in lines)

        if (is_bullets or is_numbered) and len(lines) > 1:
            items = [_LIST_BULLET.sub("", _LIST_NUMBERED.sub("", l)) for l in lines]
            blocks.append({"type": "list", "ordered": is_numbered, "items": items})
        else:
            blocks.append({"type": "paragraph", "text": " ".join(lines)})

    return blocks


# ---------------------------------------------------------------------------
# Skills extraction
# ---------------------------------------------------------------------------

_TECH_SKILLS: list[str] = sorted([
    # Languages
    "python", "javascript", "typescript", "java", "go", "golang", "rust", "ruby",
    "c++", "c#", "swift", "kotlin", "scala", "php", "perl", "elixir",
    # Frontend
    "react", "vue", "angular", "next.js", "svelte", "html", "css", "tailwind",
    # Backend
    "node.js", "django", "flask", "fastapi", "spring", "rails", "express", "graphql",
    # Data / storage
    "sql", "postgresql", "mysql", "sqlite", "mongodb", "redis", "cassandra", "elasticsearch",
    "bigquery", "snowflake", "databricks",
    # Data pipeline / analytics
    "spark", "kafka", "airflow", "dbt", "dagster", "pandas", "numpy", "scikit-learn",
    # Cloud & DevOps
    "aws", "gcp", "azure", "docker", "kubernetes", "terraform", "ansible", "jenkins",
    "github actions", "ci/cd", "git", "linux",
    # ML / AI
    "machine learning", "deep learning", "nlp", "llm", "pytorch", "tensorflow",
    "transformers", "langchain", "openai", "computer vision",
    # Architecture / methods
    "rest api", "grpc", "microservices", "agile", "scrum",
], key=lambda s: -len(s))  # Longest first to avoid partial-match shadowing


def extract_skills_from_doc(blocks: DescriptionDoc) -> list[str]:
    """Scan description blocks for known tech skill keywords."""
    parts: list[str] = []
    for b in blocks:
        if b["type"] in ("list", "skills_tag"):
            parts.extend(b.get("items", []))
        else:
            text = b.get("text")
            if text:
                parts.append(text)

    combined = " " + " ".join(parts).lower() + " "
    found: list[str] = []
    for skill in _TECH_SKILLS:
        pattern = r"(?<!\w)" + re.escape(skill) + r"(?!\w)"
        if re.search(pattern, combined):
            found.append(skill)
    return found


# ---------------------------------------------------------------------------
# Domain classification (keyword rules)
# ---------------------------------------------------------------------------
# Ordered by specificity — first match wins.

_DOMAIN_PATTERNS: list[tuple[str, list[str]]] = [
    # Domain-specific "engineer/developer" patterns must come BEFORE the broad
    # engineering catch-all so "Sales Engineer" doesn't get mis-classified.
    ("data", [
        "data scientist", "data science", "data engineer", "machine learning engineer",
        "ml engineer", "ai engineer", "analytics engineer", "nlp engineer",
        "computer vision", "deep learning", "llm engineer", "data analyst",
        "research scientist", "applied scientist",
    ]),
    ("customer_success", [
        "customer success", "customer support", "customer service",
        "technical support", "support engineer", "account success",
    ]),
    ("sales", [
        "sales engineer", "solutions engineer", "pre-sales", "presales",
        "account executive", "account manager", "business development",
        " bdr", " sdr", "revenue manager", " sales ",
    ]),
    # Engineering — broad; all domain-specific engineer roles are caught above
    ("engineering", [
        "software engineer", "software developer", "backend engineer", "frontend engineer",
        "full stack", "fullstack", "full-stack", "devops engineer", "platform engineer",
        "sre", "site reliability", "cloud engineer", "mobile engineer", "ios engineer",
        "android engineer", "embedded", "firmware", "systems engineer", "security engineer",
        "qa engineer", "test engineer", "web developer", "web engineer",
        "python engineer", "java engineer", "go engineer", "rust engineer",
        "ruby engineer", "typescript engineer", "kotlin engineer",
        "python developer", "java developer", "go developer",
        # Generic fallback — placed last so specific domains above win
        " engineer", " developer",
    ]),
    ("product", [
        "product manager", "product owner", "product lead", "technical program manager",
        "tpm", "program manager",
    ]),
    ("design", [
        "ux designer", "ui designer", "product designer", "graphic designer",
        "visual designer", "interaction designer", "design lead",
    ]),
    ("marketing", [
        "marketing", "growth hacker", "seo specialist", "content marketer",
        "brand manager", "demand generation", "performance marketing", "copywriter",
        "social media manager",
    ]),
    ("finance", [
        "finance manager", "financial analyst", "accounting", "controller",
        "cfo", "treasury", "tax manager", "auditor",
    ]),
    ("operations", [
        "operations manager", "supply chain", "logistics manager", "procurement",
        "office manager", "chief of staff", "business operations",
    ]),
    ("hr", [
        "recruiter", "talent acquisition", "hr manager", "human resources",
        "people operations", "people partner",
    ]),
    ("legal", [
        "legal counsel", "attorney", "paralegal", "compliance manager",
        "contract manager",
    ]),
]


def classify_domain(title: str, blocks: DescriptionDoc) -> str | None:
    """Return the most likely job domain from the title, falling back to headings."""
    title_lower = " " + title.lower() + " "
    for domain, keywords in _DOMAIN_PATTERNS:
        for kw in keywords:
            if kw in title_lower:
                return domain

    heading_text = " ".join(
        b["text"].lower() for b in blocks if b.get("type") == "heading" and b.get("text")
    )
    if heading_text:
        for domain, keywords in _DOMAIN_PATTERNS:
            for kw in keywords:
                if kw in heading_text:
                    return domain

    return None