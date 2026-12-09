"""Release calendar: announced releases of your artists are remembered, and the day they come out their focus
track is added to the current Release Radar (and downloaded), instead of waiting for next Friday's build."""
from __future__ import annotations

import json
import logging
from datetime import date

from .db import now
from .generators import focus_track
from .models import norm, track_key

log = logging.getLogger("dailydig.releases")


def _key(artist: str, album: str) -> str:
    return f"{norm(artist)}|{norm(album)}"


async def sync_calendar(ctx) -> dict:
    """Store upcoming releases, then release the ones whose date has come."""
    out = {"announced": 0, "released": 0}
    if ctx.lb.enabled and ctx.settings.lb_user:
        try:
            rels = await ctx.lb.fresh_releases(days=30, future=True)
        except Exception as e:  # noqa: BLE001
            log.warning("fresh releases failed: %s", e)
            rels = []
        today = date.today().isoformat()
        for rel in rels:
            artist, album, rd = rel.get("artist_credit_name"), rel.get("release_name"), (rel.get("release_date") or "")[:10]
            if not (artist and album and rd) or rd <= today:
                continue
            out["announced"] += ctx.db.execute(
                "INSERT OR IGNORE INTO upcoming_releases(release_key,artist,album,artist_mbid,release_date,confidence,"
                "tags_json,added_at) VALUES(?,?,?,?,?,?,?,?)",
                (_key(artist, album), artist, album, (rel.get("artist_mbids") or [None])[0], rd,
                 float(rel.get("confidence") or 0.6), json.dumps(rel.get("release_tags") or []), now()))
    out["released"] = await release_due(ctx)
    return out


async def release_due(ctx) -> int:
    today = date.today().isoformat()
    due = ctx.db.query("SELECT * FROM upcoming_releases WHERE done_at IS NULL AND release_date<=?", (today,))
    pl = ctx.db.one("SELECT * FROM playlists WHERE kind='release_radar'")
    if not due:
        return 0
    if not pl or not pl["enabled"] or not ctx.deezer.enabled:
        for r in due:
            _done(ctx, r["release_key"], "release radar or deezer disabled")
        return 0
    added = 0
    for r in due:
        try:
            t = await focus_track(ctx, r["artist"], r["album"])
        except Exception as e:  # noqa: BLE001 - try again tomorrow (catalogues lag the release date)
            log.info("focus track for %s failed: %s", r["album"], e)
            continue
        if not t:
            if r["release_date"] < _days_ago(7):
                _done(ctx, r["release_key"], "not found on Deezer after a week")
            continue
        tk = track_key(None, r["artist"], t["title"])
        if ctx.db.one("SELECT 1 FROM playlist_tracks WHERE playlist_id=? AND track_key=? AND status!='retired'",
                      (pl["id"], tk)):
            _done(ctx, r["release_key"], "already in Release Radar")
            continue
        last = ctx.db.one("SELECT run_id, MAX(position) p FROM playlist_tracks WHERE playlist_id=? AND status!='retired'",
                          (pl["id"],))
        user = ctx.settings.lb_user or "me"
        rid = ctx.db.insert(
            "INSERT INTO playlist_tracks(playlist_id,run_id,track_key,position,title,artist,artist_mbid,duration_ms,"
            "generator,reason,score,status,added_at,in_library) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,0)",
            (pl["id"], (last and last["run_id"]) or "calendar", tk, ((last and last["p"]) or -1) + 1, t["title"],
             r["artist"], r["artist_mbid"], (t.get("duration") or 0) * 1000 or None, "fresh",
             f"Out today · {r['album']}", 100.0, "pending", now()))
        ctx.db.execute(
            "INSERT INTO seen_ledger(track_key,user,first_offered,last_offered,times_offered,cooldown_until) "
            "VALUES(?,?,?,?,1,?) ON CONFLICT(track_key,user) DO UPDATE SET last_offered=excluded.last_offered",
            (tk, user, now(), now(), 9e12))
        if ctx.settings.auto_download:
            ctx.queue.enqueue("download_track", {"id": rid}, dedupe_key=f"dl:{rid}", max_attempts=2)
        ctx.queue.enqueue("deliver_playlist", {"playlist_id": pl["id"], "waits": 0}, run_at=now() + 30,
                          dedupe_key=f"deliver:{pl['id']}")
        _done(ctx, r["release_key"], f"added {t['title']}")
        added += 1
    return added


def _days_ago(n: int) -> str:
    from datetime import timedelta
    return (date.today() - timedelta(days=n)).isoformat()


def _done(ctx, key: str, result: str) -> None:
    ctx.db.execute("UPDATE upcoming_releases SET done_at=?, result=? WHERE release_key=?", (now(), result, key))


def upcoming(ctx, limit: int = 50) -> list[dict]:
    return [dict(r) for r in ctx.db.query(
        "SELECT artist, album, release_date, done_at, result FROM upcoming_releases "
        "ORDER BY (done_at IS NOT NULL), release_date LIMIT ?", (limit,))]
