"""resolve -> verify -> download (pluggable backend) -> post-validate -> MBID-tag."""
from __future__ import annotations

import asyncio
import json
import logging
import os

from .. import activity
from ..models import norm
from . import files
from .backends import DLRequest, DownloadError, RetryLater, get_backend  # noqa: F401  (RetryLater re-exported)
from .matcher import pick_best, verify

log = logging.getLogger("dailydig.download")


def _album_hint(ctx, artist: str, title: str, vid: str) -> dict:
    """Album id/name/thumbnail from the cached YTM search that picked this video (if any)."""
    r = ctx.db.one("SELECT value FROM kv_cache WHERE key=?", (f"ytm:search:{norm(artist)}|{norm(title)}",))
    if r:
        try:
            for c in json.loads(r["value"]) or []:
                if c.get("video_id") == vid:
                    return {"album": c.get("album"), "album_id": c.get("album_id"), "thumbnail": c.get("thumbnail")}
        except (ValueError, TypeError, AttributeError):
            pass
    return {}


def _set(ctx, row_id: int, **cols) -> None:
    sets = ", ".join(f"{k}=?" for k in cols)
    ctx.db.execute(f"UPDATE playlist_tracks SET {sets} WHERE id=?", (*cols.values(), row_id))


async def resolve_mbid(ctx, artist: str, title: str) -> dict | None:
    if not ctx.mb.enabled:
        return None

    async def f():
        return await ctx.mb.search_recording(artist, title)
    return await ctx.cache.get_or_fetch(f"mb:rec:{norm(artist)}|{norm(title)}", f, 30 * 86400, miss_ttl=12 * 3600)


async def download_track(ctx, row_id: int) -> dict:
    row = ctx.db.one("SELECT * FROM playlist_tracks WHERE id=?", (row_id,))
    if not row:
        return {"skipped": "missing"}
    # "downloading" here means an earlier attempt died mid-way (restart, lost lease): resume it, or the row
    # would stay "downloading" forever. Only one download job per row can exist (dedupe_key dl:<id>).
    if row["status"] not in ("pending", "failed", "approved", "downloading"):
        return {"skipped": row["status"]}
    pl = ctx.db.one("SELECT name FROM playlists WHERE id=?", (row["playlist_id"],))
    activity.log(f"{row['artist']} - {row['title']}" + (f"  [{pl['name']}]" if pl else ""), phase="resolving")
    _set(ctx, row_id, status="downloading", error=None)
    try:
        return await _download(ctx, row)
    except RetryLater:
        _set(ctx, row_id, status="pending")
        raise
    except asyncio.CancelledError:
        _set(ctx, row_id, status="pending")       # shutdown: the requeued job picks it up again
        raise
    except Exception as e:  # noqa: BLE001
        _set(ctx, row_id, status="failed", error=f"{type(e).__name__}: {e}"[:500])
        raise


async def _download(ctx, row) -> dict:
    rid, title, artist = row["id"], row["title"], row["artist"]
    expected_s = row["duration_ms"] / 1000 if row["duration_ms"] else None
    mbid, amb = row["recording_mbid"], row["artist_mbid"]

    if not mbid:
        activity.log("Looking up the MusicBrainz recording")
        r = await resolve_mbid(ctx, artist, title)
        activity.log(f"MusicBrainz: {r['mbid']}" if r else "MusicBrainz: no recording found (no MBID tags)")
        if r:
            mbid, amb = r["mbid"], amb or r.get("artist_mbid")
            expected_s = expected_s or (r["duration_ms"] / 1000 if r.get("duration_ms") else None)
            _set(ctx, rid, recording_mbid=mbid, artist_mbid=amb)

    vid = row["video_id"]
    if not vid:
        async def search():
            return await ctx.ytm.search_songs(f"{artist} {title}", limit=5)
        activity.log("Searching YouTube Music", phase="matching")
        results = await ctx.cache.get_or_fetch(f"ytm:search:{norm(artist)}|{norm(title)}", search, 6 * 3600)
        verdict = pick_best(title, artist, expected_s, results or [])
        activity.log(f"{len(results or [])} results, best: {verdict.level} (score {verdict.score:.0f}/100)"
                     + (f" -> {verdict.video_id}" if verdict.video_id else ""))
        match = json.dumps({"level": verdict.level, "score": round(verdict.score, 3), "reasons": verdict.reasons[:6]})
        if verdict.level == "reject":
            activity.log("No confident match: " + "; ".join(verdict.reasons[:3]), phase="failed")
            _set(ctx, rid, status="failed", match_json=match,
                 error="no confident match: " + "; ".join(verdict.reasons)[:300])
            return {"status": "failed", "reasons": verdict.reasons}
        if verdict.level != "accept" or always_review(ctx):
            why = "; ".join(verdict.reasons)[:300]
            activity.log(f"Sent to manual review ({verdict.level})", phase="review")
            _set(ctx, rid, status="review", video_id=verdict.video_id, match_json=match,
                 error=f"{verdict.level}: {why}" + (" (manual review on)" if verdict.level == "accept" else ""))
            return {"status": "review", "reasons": verdict.reasons}
        vid = verdict.video_id
        _set(ctx, rid, video_id=vid, match_json=match)

    req = DLRequest(video_id=vid, url=ctx.ytm.watch_url(vid), title=title, artist=artist, duration_s=expected_s,
                    recording_mbid=mbid, artist_mbid=amb, **_album_hint(ctx, artist, title, vid))
    activity.log(f"Source: {req.url}", phase="downloading")
    path = await get_backend(ctx).download(req)
    if not path or not os.path.exists(path):
        raise DownloadError("download finished but no audio file was found")

    activity.log("Checking the file (ffprobe, bitrate floor, duration)", phase="validating")
    ok, why = await asyncio.to_thread(files.validate, path, expected_s)
    if not ok:
        activity.log(f"Rejected: {why}", phase="failed")
        try:
            os.remove(path)
        except OSError:
            pass
        _set(ctx, rid, status="failed", error=f"post-validation: {why}")
        return {"status": "failed", "reason": why}
    tagged = await asyncio.to_thread(files.write_mbids, path, mbid, amb)
    activity.log("MBID tags written" if tagged else "No MBID to tag")
    _set(ctx, rid, status="downloaded", file_path=path, error=None)
    activity.log(f"Downloaded: {path}", phase="done")
    return {"status": "downloaded", "path": path, "tagged": tagged}


def approve(ctx, row_id: int, video_id: str | None = None) -> bool:
    """Manual review decision overrides the matcher."""
    row = ctx.db.one("SELECT video_id FROM playlist_tracks WHERE id=?", (row_id,))
    if not row:
        return False
    vid = video_id or row["video_id"]
    if not vid:
        return False
    _set(ctx, row_id, status="approved", video_id=vid, error=None, match_json=json.dumps({"level": "manual"}))
    ctx.queue.enqueue("download_track", {"id": row_id}, dedupe_key=f"dl:{row_id}", max_attempts=2)
    return True

def always_review(ctx) -> bool:
    v = ctx.db.kv_get("always_review")
    return ctx.settings.always_review if v is None else bool(v)


async def review_info(ctx, row_id: int, query: str | None = None) -> dict | None:
    """What we were looking for + every YTM candidate with its matcher verdict, for the review popup."""
    row = ctx.db.one("SELECT * FROM playlist_tracks WHERE id=?", (row_id,))
    if not row:
        return None
    expected_s = row["duration_ms"] / 1000 if row["duration_ms"] else None
    q = (query or "").strip() or f"{row['artist']} {row['title']}"

    async def search():
        return await ctx.ytm.search_songs(q, limit=10)
    results = await ctx.cache.get_or_fetch(f"ytm:search10:{norm(q)}", search, 3600) or []
    rank = {"accept": 3, "verify": 2, "review": 1, "reject": 0}
    cands = []
    for c in results:
        v = verify(row["title"], row["artist"], expected_s, cand_title=c["title"], cand_artists=c["artists"],
                   cand_duration_s=c.get("duration_s"), video_id=c["video_id"])
        cands.append({**c, "level": v.level, "score": v.score, "reasons": v.reasons,
                      "url": ctx.ytm.watch_url(c["video_id"]), "current": c["video_id"] == row["video_id"]})
    cands.sort(key=lambda c: (rank[c["level"]], c["score"]), reverse=True)
    return {"query": q, "candidates": cands,
            "wanted": {"id": row["id"], "title": row["title"], "artist": row["artist"], "duration_s": expected_s,
                       "recording_mbid": row["recording_mbid"], "status": row["status"], "error": row["error"],
                       "video_id": row["video_id"], "reason": row["reason"]}}