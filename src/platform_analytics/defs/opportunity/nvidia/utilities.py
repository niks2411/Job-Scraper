"""Helper functions for the NVIDIA jobs pipeline."""
import re
import hashlib
import html
from datetime import datetime, timezone, timedelta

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
    # Normalize line breaks
    text = re.sub(r"\r\n|\r|\n", "\n", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    # Strip whitespace on individual lines
    lines = [line.strip() for line in text.split("\n")]
    text = "\n".join(lines)
    # Normalize consecutive horizontal spaces
    text = re.sub(r"[ \t]+", " ", text)
    return text.strip()

def get_work_mode(text: str) -> str:
    t = str(text).lower()
    if "remote" in t or "work from home" in t or "wfh" in t:
        return "Remote"
    if "hybrid" in t:
        return "Hybrid"
    return "Onsite"

def generate_job_hash(job_req_id: str) -> str:
    """Generate a unique SHA256 hash using jobReqId."""
    s = str(job_req_id or "").strip()
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def parse_workday_posted_on(posted_on_str: str) -> str:
    """Parse relative Workday postedOn text (e.g., 'Posted Today') into 'YYYY-MM-DD'."""
    if not posted_on_str:
        return ""
    
    today = datetime.now(timezone.utc).date()
    p = str(posted_on_str).lower().strip()
    
    if "today" in p:
        return today.strftime("%Y-%m-%d")
    
    if "yesterday" in p:
        return (today - timedelta(days=1)).strftime("%Y-%m-%d")
        
    # Check for "Posted X Days Ago" or "Posted X Day Ago"
    match = re.search(r"posted\s+(\d+)\s+day", p)
    if match:
        days = int(match.group(1))
        return (today - timedelta(days=days)).strftime("%Y-%m-%d")
        
    # Check for "Posted 30+ Days Ago"
    if "30+" in p:
        return (today - timedelta(days=30)).strftime("%Y-%m-%d")
        
    # Fallback to check if a numeric value is anywhere in the string
    match_num = re.search(r"(\d+)", p)
    if match_num:
        days = int(match_num.group(1))
        return (today - timedelta(days=days)).strftime("%Y-%m-%d")
        
    return ""

def calculate_score(title: str, location: str, country: str = "") -> int:
    """Calculate priority score for NVIDIA job postings based on target keywords."""
    score = 0
    t = str(title).lower()
    loc = str(location).lower()
    cnt = str(country).lower()

    # India +50
    is_india = False
    loc_words = re.split(r"\W+", loc)
    cnt_words = re.split(r"\W+", cnt)
    if "india" in loc_words or "india" in cnt_words:
        is_india = True
    if is_india:
        score += 50

    # Remote +30
    if "remote" in loc or "remote" in t:
        score += 30

    # Software Engineer +20
    if "software" in t and ("engineer" in t or "developer" in t):
        score += 20
    elif "software engineer" in t or "software engineering" in t:
        score += 20

    # AI +25
    words = re.split(r"\W+", t)
    if "ai" in words or "artificial intelligence" in t:
        score += 25

    # ML +25
    if "ml" in words or "machine learning" in t or "deep learning" in t:
        score += 25

    # Data +15
    if "data" in t:
        score += 15

    # Intern +10
    if "intern" in t or "internship" in t:
        score += 10

    return score

# Global stats tracking for logging
STATS = {
    "jobs_fetched": 0,
    "jobs_detailed": 0,
    "jobs_new": 0,
    "jobs_duplicate": 0,
    "jobs_saved": 0
}

