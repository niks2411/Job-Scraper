from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Any, List


@dataclass
class RawSignal:
    id: str
    source: str
    created_at: datetime
    payload: Dict[str, Any]


@dataclass
class KeywordRecord:
    keyword: str
    canonical: str
    cluster: str | None
    source_signals: Dict[str, Any]
    gsc_impressions: int = 0
    gsc_clicks: int = 0
    gsc_avg_position: float | None = None
    trend_velocity: float = 0.0
    autocomplete_variants: int = 0
    paa_count: int = 0
    ga4_conversions: int = 0
    content_gap: bool = False
    onpage_score: float = 0.0
    kos: float = 0.0
    created_at: datetime | None = None
    updated_at: datetime | None = None
    raw_sources: Dict[str, Any] | None = None
    has_featured_snippet: bool = False
    serp_competition_score: float = 0.0   # derived from SERP
    search_demand_score: float = 0.0
    trend_score: float = 0.0
    intent_score: float = 0.0
    competition_score: float = 0.0
    conversion_score: float = 0.0


@dataclass
class SerpSignal:
    keyword: str
    canonical: str
    top_urls: List[Dict[str, Any]]
    paa_questions: List[str]
    has_featured_snippet: bool
    source: str
    collected_at: datetime


@dataclass(frozen=True)
class ScoredKeyword:
    keyword: str
    canonical: str
    cluster: str | None
    kos: float
    search_demand_score: float
    trend_score: float
    intent_score: float
    competition_score: float
    conversion_score: float
    gsc_impressions: int
    gsc_clicks: int
    gsc_avg_position: float | None
    trend_velocity: float
    autocomplete_variants: int
    paa_count: int
    content_gap: bool
    has_featured_snippet: bool
    onpage_score: float
    source_breakdown: Dict[str, Any]
    scored_at: datetime
    priority_label: str
    raw_sources: Dict[str, Any] | None = None
