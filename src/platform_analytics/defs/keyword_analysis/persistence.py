import os
import uuid

import dagster as dg
from sqlalchemy import insert, select, update, create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert

from platform_analytics.defs.keyword_analysis.models import RawSignal, ScoredKeyword, SerpSignal
from platform_analytics.defs.keyword_analysis.storage.dto.keywords import keywords
from platform_analytics.defs.keyword_analysis.storage.dto.raw_signals import raw_signals
from platform_analytics.defs.keyword_analysis.storage.dto.keywords_weekly_snapshot import keyword_weekly_snapshot
from platform_analytics.defs.keyword_analysis.storage.dto.serp_snapshot import serp_snapshot
from platform_analytics.defs.keyword_analysis.storage.engine import metadata
from platform_analytics.defs.keyword_analysis.utilities import now_utc, get_week_start

DATABASE_URL = os.environ.get(
    "POSTGRES_URL",
    "postgresql://manpreetsingh25:bedindustries25@postgresql-206149-0.cloudclusters.net:10007/test"
)

engine = create_engine(DATABASE_URL, future=True)


def init_db():
    metadata.create_all(engine)


@dg.asset
def persisted_raw_signals(
        gsc_raw: list[RawSignal],
        trends_raw: list[RawSignal],
        autocomplete_raw: list[RawSignal],
        reddit_raw: list[RawSignal],
) -> list[RawSignal]:
    signals = gsc_raw + trends_raw + autocomplete_raw + reddit_raw

    init_db()
    with engine.begin() as conn:
        for s in signals:
            conn.execute(
                insert(raw_signals).values(
                    id=uuid.uuid4(),
                    source_platform=s.source,
                    source_id=s.id,
                    payload=s.payload,
                    collected_at=s.created_at,
                    created_at=now_utc(),
                )
            )
    return signals


@dg.asset
def persisted_keywords(
        scored_keywords: list[ScoredKeyword],
) -> None:
    init_db()
    with engine.begin() as conn:
        for k in scored_keywords:
            exists = conn.execute(
                select(keywords).where(
                    keywords.c.canonical == k.canonical
                )
            ).first()

            row = {
                "keyword": k.keyword,
                "canonical": k.canonical,
                "cluster": k.cluster,
                "search_demand_score": k.search_demand_score,
                "trend_score": k.trend_score,
                "intent_score": k.intent_score,
                "competition_score": k.competition_score,
                "conversion_score": k.conversion_score,
                "gsc_impression": k.gsc_impressions,
                "gsc_click": k.gsc_clicks,
                "gsc_average_position": k.gsc_avg_position,
                "trend_velocity": k.trend_velocity,
                "kos": k.kos,
                "raw_source": k.raw_sources,
                "autocomplete_variant": k.autocomplete_variants,
                "paa_count": k.paa_count,
                "content_gap": k.content_gap,
                "has_featured_snippet": k.has_featured_snippet,
                "onpage_score": k.onpage_score,
                "source_breakdown": k.source_breakdown,
                "scored_at": k.scored_at,
                "priority_label": k.priority_label,
                "created_at": now_utc(),
                "updated_at": now_utc(),
            }

            if exists:
                conn.execute(
                    update(keywords)
                    .where(keywords.c.canonical == k.canonical)
                    .values(**row)
                )
            else:
                conn.execute(keywords.insert().values(**row))


@dg.asset
def keyword_weekly_snapshot_asset(scored_keywords: list[ScoredKeyword]) -> None:
    """
    Persist weekly snapshot of keyword scores.
    One row per (keyword, week_start).
    """

    init_db()  # safe, idempotent
    week_start = get_week_start()
    rows = []
    for kw in scored_keywords:
        rows.append({
            "id": uuid.uuid4(),
            "keyword": kw.keyword,
            "canonical": kw.canonical,
            "cluster": kw.cluster,
            "week_start": week_start,
            "search_demand_score": kw.search_demand_score,
            "trend_score": kw.trend_score,
            "competition_score": kw.competition_score,
            "intent_score": kw.intent_score,
            "source_breakdown": kw.source_breakdown,
            "conversion_score": kw.conversion_score,
            "gsc_impression": kw.gsc_impressions,
            "gsc_click": kw.gsc_clicks,
            "gsc_average_position": kw.gsc_avg_position,
            "trend_velocity": kw.trend_velocity,
            "kos": kw.kos,
            "raw_source": kw.raw_sources,
            "autocomplete_variant": kw.autocomplete_variants,
            "paa_count": kw.paa_count,
            "content_gap": kw.content_gap,
            "has_featured_snippet": kw.has_featured_snippet,
            "onpage_score": kw.onpage_score,
            "scored_at": kw.scored_at,
            "priority_label": kw.priority_label,
            "created_at": now_utc(),
            "updated_at": now_utc()
        })

    if not rows:
        return

    stmt = (
        pg_insert(keyword_weekly_snapshot)
        .values(rows)
        .on_conflict_do_nothing(
            index_elements=["keyword", "week_start"]
        )
    )

    with engine.begin() as conn:
        conn.execute(stmt)


@dg.asset
def persist_serp_snapshots(serp_signals: list[SerpSignal]) -> None:
    """
    Persist weekly snapshot of keyword scores.
    One row per (keyword, week_start).
    """

    init_db()  # safe, idempotent
    week_start = get_week_start()
    rows = []
    for s in serp_signals:
        rows.append({
            "id": uuid.uuid4(),
            "canonical": s.canonical,
            "keyword": s.keyword,
            "top_url": s.top_urls,
            "paa_question": s.paa_questions,
            "has_featured_snippet": s.has_featured_snippet,
            "collected_at": s.collected_at,
            "week_start": week_start,
        })

    if not rows:
        return

    stmt = (
        pg_insert(serp_snapshot)
        .values(rows)
        .on_conflict_do_nothing(
            index_elements=["keyword", "week_start"]
        )
    )

    with engine.begin() as conn:
        conn.execute(stmt)
