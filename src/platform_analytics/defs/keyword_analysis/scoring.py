import dagster as dg
from platform_analytics.defs.keyword_analysis.models import KeywordRecord, SerpSignal, ScoredKeyword
from platform_analytics.defs.keyword_analysis.utilities import now_utc


@dg.asset
def scored_keywords(
        normalized_keywords: list[KeywordRecord],
        serp_signals: list[SerpSignal],
) -> list[ScoredKeyword]:
    out: list[ScoredKeyword] = []

    serp_map = {s.canonical: s for s in serp_signals}
    for kw in normalized_keywords:
        canonical = kw.canonical
        serp = serp_map.get(canonical)

        paa_count = len(serp.paa_questions) if serp else 0
        has_snippet = serp.has_featured_snippet if serp else False

        competition_score = 0.8 if has_snippet else 0.4
        intent_score = min(1.0, 0.3 + paa_count * 0.15)

        total_score = (
                0.4 * kw.search_demand_score
                + 0.3 * kw.trend_score
                + 0.2 * intent_score
                + 0.1 * (1 - competition_score)
        )

        priority = "P2"
        if total_score >= 0.75:
            priority = "P0"
        elif total_score >= 0.5:
            priority = "P1"
        else:
            priority = "P2"

        scored = ScoredKeyword(
            keyword=kw.keyword,
            canonical=kw.canonical,
            cluster=kw.cluster,
            kos=total_score,
            search_demand_score=kw.search_demand_score,
            trend_score=kw.trend_score,
            intent_score=kw.intent_score,
            competition_score=kw.competition_score,
            conversion_score=kw.conversion_score,
            gsc_impressions=kw.gsc_impressions,
            gsc_clicks=kw.gsc_clicks,
            gsc_avg_position=kw.gsc_avg_position,
            trend_velocity=kw.trend_velocity,
            autocomplete_variants=kw.autocomplete_variants,
            paa_count=kw.paa_count,
            content_gap=kw.content_gap,
            has_featured_snippet=kw.has_featured_snippet,
            onpage_score=kw.onpage_score,
            source_breakdown=kw.source_signals,
            raw_sources=kw.raw_sources,
            priority_label=priority,
            scored_at=now_utc()
        )
        out.append(scored)

    return out
