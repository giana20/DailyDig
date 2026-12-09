"""Weekly offline evaluation: how good were the picks of the last two weeks, measured against what you
actually played afterwards. Stored in eval_reports and charted on the System page.

hit_rate      share of offered tracks you went on to play through
skip_rate     share of offered tracks you skipped (needs scrobbles through DailyDig's ingest)
save_rate     share of offered tracks you starred / liked
recall        of the tracks you discovered in the window (first-ever play), the share DailyDig had offered
              before you played them: the "did we find what you ended up loving" number
coverage      distinct artists / offered tracks (1.0 = every pick a different artist)
novelty       share of offered tracks by artists you had never played when they were offered
popularity    mean popularity percentile of offered tracks that have one (lower = more obscure)
per_generator hit rate by candidate source
"""
from __future__ import annotations

import json
from collections import defaultdict

from .db import now
from .models import norm

WINDOW_DAYS = 14


def _name_key(artist: str, title: str) -> str:
    return f"n:{norm(artist)}|{norm(title)}"


def compute(ctx, window_days: int = WINDOW_DAYS, *, end: float | None = None) -> dict:
    user = ctx.settings.lb_user or "me"
    end = end or now()
    start = end - window_days * 86400
    offered = ctx.db.query(
        "SELECT track_key, title, artist, generator, added_at, features_json, popularity FROM playlist_tracks "
        "WHERE added_at>=? AND added_at<? AND in_library=0 AND generator NOT IN ('history','library')",
        (start, end))
    events = ctx.db.query("SELECT track_key, title, artist, played_at, outcome FROM play_events WHERE user=?", (user,))
    first_play: dict[str, int] = {}
    completed: dict[str, list[int]] = defaultdict(list)
    skipped: dict[str, list[int]] = defaultdict(list)
    for e in events:
        for k in (e["track_key"], _name_key(e["artist"], e["title"])):
            oc = e["outcome"] or "completed"
            if oc == "completed":
                completed[k].append(e["played_at"])
                first_play[k] = min(first_play.get(k, e["played_at"]), e["played_at"])
            elif oc == "skipped":
                skipped[k].append(e["played_at"])
    stars = {r["target_id"] for r in ctx.db.query(
        "SELECT target_id FROM feedback WHERE user=? AND action IN ('star','love')", (user,))}

    n = len(offered)
    hits = skips = saves = new_artist = 0
    pops: list[float] = []
    per_gen: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    offered_at: dict[str, float] = {}
    for r in offered:
        keys = {r["track_key"], _name_key(r["artist"], r["title"])}
        added = r["added_at"]
        for k in keys:
            offered_at[k] = min(offered_at.get(k, added), added)
        hit = any(ts >= added for k in keys for ts in completed.get(k, []))
        hits += hit
        skips += (not hit) and any(ts >= added for k in keys for ts in skipped.get(k, []))
        saves += any(k in stars for k in keys)
        g = per_gen[r["generator"] or "unknown"]
        g[0] += 1
        g[1] += hit
        try:
            f = json.loads(r["features_json"] or "{}").get("f", {})
            new_artist += float(f.get("log_plays", 1)) == 0.0
        except ValueError:
            pass
        if r["popularity"] is not None:
            pops.append(float(r["popularity"]))

    # songs first played inside the window, counted once each by their name key
    disc_names = {k for k in first_play if k.startswith("n:") and start <= first_play[k] < end}
    found = sum(1 for k in disc_names if k in offered_at and offered_at[k] <= first_play[k])
    artists = {norm(r["artist"]) for r in offered}
    rate = (lambda x: round(x / n, 3) if n else None)
    return {
        "window_days": window_days, "offered": n, "hit_rate": rate(hits), "skip_rate": rate(skips),
        "save_rate": rate(saves), "recall": round(found / len(disc_names), 3) if disc_names else None,
        "discovered": len(disc_names), "found_by_dailydig": found,
        "coverage": round(len(artists) / n, 3) if n else None, "novelty": rate(new_artist),
        "popularity": round(sum(pops) / len(pops), 1) if pops else None,
        "per_generator": {g: {"offered": v[0], "hit_rate": round(v[1] / v[0], 3)} for g, v in sorted(per_gen.items())},
    }


def run_report(ctx) -> dict:
    m = compute(ctx)
    ctx.db.insert("INSERT INTO eval_reports(created_at, window_days, metrics_json) VALUES(?,?,?)",
                  (now(), m["window_days"], json.dumps(m)))
    return m


def reports(ctx, limit: int = 26) -> list[dict]:
    rows = ctx.db.query("SELECT created_at, metrics_json FROM eval_reports ORDER BY id DESC LIMIT ?", (limit,))
    return [{"at": r["created_at"], **json.loads(r["metrics_json"])} for r in reversed(rows)]
