"""Trending subsystem: collect public charts per region, fuse them, track momentum over 90 days.

fused score = sum over sources of TRUST[source] / (60 + rank)      (Reciprocal Rank Fusion, k = 60)
momentum    = fused rank today vs. the previous stored day; days on chart; peak
velocity    = fused rank 3 days ago - rank today (new entries count as coming from rank 101)
"""
from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta

from .db import now
from .models import norm
from .providers.charts import SOURCES, TRUST

log = logging.getLogger("dailydig.trending")
RRF_K = 60
KEEP_DAYS = 90
OUT_OF_CHART = 101
_ARTIST_SPLIT = re.compile(r",| & | x | feat\.? | ft\.? | with | and ", re.I)


def chart_key(artist: str, title: str) -> str:
    first = _ARTIST_SPLIT.split(artist or "")[0]
    return f"{norm(first)}|{norm(title)}"


def regions(ctx) -> list[str]:
    r = (ctx.settings.region or "us").lower()
    return [r] if r == "global" else [r, "global"]


def disabled_sources(ctx) -> set[str]:
    return set(ctx.db.kv_get("charts_disabled", []))


async def refresh(ctx) -> dict:
    """Fetch every enabled source for the user's region (+ global) and store today's snapshot."""
    ch = ctx.providers.get("charts")
    if not ch or not ch.enabled:
        return {"skipped": "charts provider disabled"}
    today, out = date.today().isoformat(), {}
    off = disabled_sources(ctx)
    for region in regions(ctx):
        for src in SOURCES:
            if src in off or (src == "deezer" and region != "global"):   # Deezer only has a global chart
                continue
            if src == "deezer" and not ctx.deezer.enabled or src == "ytm" and not ctx.ytm.enabled:
                continue
            try:
                entries = await ch.fetch(src, region)
            except Exception as e:  # noqa: BLE001 - one dead chart must not stop the others
                log.warning("chart %s/%s failed: %s", src, region, e)
                out[f"{src}:{region}"] = f"error: {e}"
                continue
            if entries:
                ctx.db.execute(
                    "INSERT INTO charts(source,region,date,kind,entries_json) VALUES(?,?,?,?,?) "
                    "ON CONFLICT(source,region,date,kind) DO UPDATE SET entries_json=excluded.entries_json",
                    (src, region, today, "songs", json.dumps(entries)))
            out[f"{src}:{region}"] = len(entries)
    ctx.db.kv_set("charts_refreshed_at", now())
    prune(ctx)
    return out


def prune(ctx) -> int:
    cutoff = (date.today() - timedelta(days=KEEP_DAYS)).isoformat()
    return ctx.db.execute("DELETE FROM charts WHERE date < ?", (cutoff,))


def _snapshots(ctx, region: str) -> dict[str, dict[str, list[dict]]]:
    """date -> source -> entries, for one region."""
    out: dict[str, dict[str, list[dict]]] = {}
    for r in ctx.db.query("SELECT source, date, entries_json FROM charts WHERE region=? AND kind='songs'", (region,)):
        out.setdefault(r["date"], {})[r["source"]] = json.loads(r["entries_json"] or "[]")
    return out


def fuse(per_source: dict[str, list[dict]], limit: int = 100) -> list[dict]:
    items: dict[str, dict] = {}
    for src, entries in per_source.items():
        w = TRUST.get(src, 0.5)
        for e in entries:
            k = chart_key(e["artist"], e["title"])
            it = items.setdefault(k, {"key": k, "title": e["title"], "artist": e["artist"], "score": 0.0,
                                      "sources": {}})
            if src in it["sources"]:
                continue
            it["sources"][src] = e["rank"]
            it["score"] += w / (RRF_K + e["rank"])
            for extra in ("video_id", "deezer_id"):
                if e.get(extra) and not it.get(extra):
                    it[extra] = e[extra]
    ranked = sorted(items.values(), key=lambda x: -x["score"])[:limit]
    for i, it in enumerate(ranked):
        it["rank"] = i + 1
        it["score"] = round(it["score"], 5)
    return ranked


def chart(ctx, region: str | None = None, limit: int = 100) -> dict:
    """Today's (latest) fused chart with momentum, velocity, days on chart and peak."""
    region = (region or regions(ctx)[0]).lower()
    snaps = _snapshots(ctx, region)
    if region != "global" and not snaps.get(max(snaps, default=""), {}).get("deezer"):
        for d, per in _snapshots(ctx, "global").items():      # borrow the global Deezer chart for the same day
            if "deezer" in per and d in snaps:
                snaps[d]["deezer"] = per["deezer"]
    if not snaps:
        return {"region": region, "date": None, "entries": [], "sources": {}}
    days = sorted(snaps)
    fused_by_day = {d: {it["key"]: it["rank"] for it in fuse(snaps[d], limit)} for d in days}
    latest = days[-1]
    prev = days[-2] if len(days) > 1 else None
    back3 = next((d for d in reversed(days[:-1]) if date.fromisoformat(d) <= date.fromisoformat(latest) - timedelta(days=3)),
                 days[0] if len(days) > 1 else None)
    entries = fuse(snaps[latest], limit)
    for it in entries:
        k = it["key"]
        hist = [fused_by_day[d][k] for d in days if k in fused_by_day[d]]
        it["days_on_chart"] = len(hist)
        it["peak"] = min(hist)
        it["new"] = prev is not None and k not in fused_by_day[prev]
        it["delta"] = None if prev is None or it["new"] else fused_by_day[prev][k] - it["rank"]
        it["velocity"] = None if back3 is None else fused_by_day[back3].get(k, OUT_OF_CHART) - it["rank"]
    return {"region": region, "date": latest, "entries": entries,
            "sources": {s: len(e) for s, e in snaps[latest].items()}}


def momentum_label(it: dict) -> str:
    if it.get("new"):
        return "new"
    d = it.get("delta")
    if d is None or d == 0:
        return "="
    return f"▲{d}" if d > 0 else f"▼{-d}"


def viral(ctx, region: str | None = None, limit: int = 20) -> list[dict]:
    """Fastest climbers: velocity over ~3 days, then fresh entries."""
    c = chart(ctx, region)
    rising = [e for e in c["entries"] if (e.get("velocity") or 0) > 0]
    return sorted(rising, key=lambda e: (-(e["velocity"] or 0), e["rank"]))[:limit]
