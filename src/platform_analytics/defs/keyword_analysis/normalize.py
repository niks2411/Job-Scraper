import dagster as dg
from platform_analytics.defs.keyword_analysis.models import KeywordRecord, RawSignal
from platform_analytics.defs.keyword_analysis.utilities import canonicalize, now_utc


@dg.asset
def normalized_keywords(
    persisted_raw_signals: list[RawSignal],
) -> list[KeywordRecord]:

    buckets: dict[str, KeywordRecord] = {}

    for s in persisted_raw_signals:
        payload = s.payload

        candidates = []
        if s.source == "gsc":
            candidates.append(payload.get("query"))
        elif s.source == "trends":
            candidates.append(payload.get("keyword"))
            candidates += payload.get("related_queries", [])
        elif s.source == "autocomplete":
            candidates += payload.get("suggestions", [])
        elif s.source == "reddit":
            candidates += [p["title"] for p in payload.get("posts", [])]

        for c in candidates:
            if not c:
                continue
            canon = canonicalize(c)
            if canon not in buckets:
                buckets[canon] = KeywordRecord(
                    keyword=c,
                    canonical=canon,
                    cluster=None,
                    source_signals={},
                    raw_sources={},
                    created_at=now_utc(),
                    updated_at=now_utc(),
                )
            buckets[canon].raw_sources.setdefault(s.source, []).append(payload)

    return list(buckets.values())
