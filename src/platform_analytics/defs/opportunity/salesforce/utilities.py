"""Helper functions for the Salesforce jobs pipeline."""
import re
from datetime import datetime, timezone
import html
import hashlib

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def clean_html_text(text: str) -> str:
    if not text:
        return ""
    # Decode HTML entities
    text = html.unescape(text)
    # Replace non-breaking spaces with standard spaces
    text = text.replace("\xa0", " ")
    # Strip HTML tags
    text = re.sub(r"<[^>]+>", "", text)
    # Normalize line breaks (maximum of two consecutive newlines)
    text = re.sub(r"\r\n|\r|\n", "\n", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    # Strip whitespace on individual lines
    lines = [line.strip() for line in text.split("\n")]
    text = "\n".join(lines)
    # Normalize consecutive horizontal spaces
    text = re.sub(r"[ \t]+", " ", text)
    return text.strip()

def posted_within_days(posted_date_str: str, days: int = 30) -> bool:
    """Check if the job was posted within the specified number of days from today."""
    if not posted_date_str:
        return False
    try:
        # Date string typically looks like "2026-05-07"
        posted_date = datetime.strptime(posted_date_str.split("T")[0].strip(), "%Y-%m-%d").date()
        today = datetime.now(timezone.utc).date()
        delta = today - posted_date
        return 0 <= delta.days <= days
    except Exception:
        return False

def generate_job_hash(apply_url: str, job_id: str) -> str:
    """Generate a unique SHA256 hash using apply_url + job_id."""
    s = f"{apply_url or ''}{job_id or ''}"
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def calculate_score(title: str, location: str, remote_type: str, countries: list) -> int:
    """Calculate prioritization score for a job listing based on target keywords and locations."""
    score = 0
    t = str(title).lower()
    loc = str(location).lower()
    rem = str(remote_type).lower()
    
    # India +50
    is_india = False
    loc_words = re.split(r"\W+", loc)
    if "india" in loc_words:
        is_india = True
    if countries:
        for c in countries:
            if str(c).lower() in ["india", "in"]:
                is_india = True
                break
    if is_india:
        score += 50

        
    # Remote +30
    if "remote" in rem or "remote" in loc or "remote" in t:
        score += 30
        
    # Software/Developer/Engineer +20
    if "software" in t or "developer" in t or "engineer" in t:
        score += 20
        
    # Backend/Frontend/Full Stack +20
    if "backend" in t or "frontend" in t or "full stack" in t or "fullstack" in t:
        score += 20
        
    # AI/ML +25
    if "ai" in t or "ml" in t or "machine learning" in t or "artificial intelligence" in t or "deep learning" in t:
        # Avoid matches on words containing 'ai' like 'maintain' or 'detail'
        # We check word boundaries or simple substring of 'ai' / 'ml'
        words = re.split(r"\W+", t)
        if "ai" in words or "ml" in words or "machine learning" in t or "artificial intelligence" in t or "deep learning" in t:
            score += 25
        
    # Data +15
    if "data" in t:
        score += 15
        
    # Intern +10
    if "intern" in t or "internship" in t:
        score += 10
        
    return score

def get_work_mode(text: str) -> str:
    """Determine the work mode (Remote, Hybrid, Onsite) based on text."""
    t = str(text).lower()
    if "remote" in t or "work from home" in t or "wfh" in t:
        return "Remote"
    if "hybrid" in t:
        return "Hybrid"
    return "Onsite"

