"""Hand playlists to Navidrome: M3U8 in the playlists folder + Subsonic createPlaylist."""
from __future__ import annotations

import json
import logging
import os
import re

from . import activity, playlists
from .db import now  # noqa: F401

log = logging.getLogger("dailydig.deliver")
MAX_WAITS = 40          # x 30 s = 20 min of waiting for downloads before delivering what we have


def _safe(name: str) -> str:
    return re.sub(r'[\\/:*?"<>|]+', "_", name).strip() or "playlist"


def write_m3u8(ctx, name: str, rows: list) -> str | None:
    items = [r for r in rows if r["file_path"] and os.path.exists(r["file_path"])]
    if not items:
        return None
    os.makedirs(ctx.settings.playlists_dir, exist_ok=True)
    path = os.path.join(ctx.settings.playlists_dir, f"{_safe(name)}.m3u8")
    lines = ["#EXTM3U", f"#PLAYLIST:{name}"]
    for r in items:
        secs = int((r["duration_ms"] or 0) / 1000) or -1
        lines.append(f"#EXTINF:{secs},{r['artist']} - {r['title']}")
        # forward slashes: Navidrome runs on Linux even when the playlist is written from Windows
        lines.append(os.path.relpath(r["file_path"], ctx.settings.playlists_dir).replace(os.sep, "/"))
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    os.replace(tmp, path)
    return path


async def deliver_playlist(ctx, playlist_id: int, waits: int = 0) -> dict:
    pl = ctx.db.one("SELECT * FROM playlists WHERE id=?", (playlist_id,))
    rows = ctx.db.query("SELECT * FROM playlist_tracks WHERE playlist_id=? AND status!='retired' ORDER BY position",
                        (playlist_id,))
    if not pl or not rows:
        return {"delivered": 0}
    busy = [r for r in rows if r["status"] in ("pending", "downloading", "approved")]
    if busy and waits < MAX_WAITS:
        activity.log(f"{pl['name']}: waiting for {len(busy)} download(s) to finish (check {waits + 1} of {MAX_WAITS})",
                     phase="waiting for downloads")
        return {"wait": 30, "pending": len(busy)}
    if busy:
        activity.log(f"Gave up waiting after {MAX_WAITS} checks, delivering without {len(busy)} track(s)")

    cfg = json.loads(pl["config_json"] or "{}")
    mode = playlists.delivery_mode(cfg)
    ready = [r for r in rows if r["status"] in ("downloaded", "delivered", "library")]
    out: dict = {"tracks": len(ready), "waiting_on": len(busy), "delivery": mode}
    activity.log(f"Delivering {pl['name']}: {len(ready)} tracks ({mode})", phase="delivering")
    nd = ctx.navidrome
    nd_ok = nd.configured and nd.enabled
    if mode == "m3u8" or not nd_ok:
        out["m3u8"] = write_m3u8(ctx, pl["name"], [r for r in ready if r["status"] != "library"])
        if mode == "subsonic":
            out["note"] = "Navidrome is not configured: library tracks cannot be delivered"
    try:
        if nd_ok and any(r["status"] == "downloaded" for r in ready):
            activity.log("Navidrome: scanning the library for the new files")
            await nd.start_scan(wait=True)   # imports new files (and the m3u8, in m3u8 mode)
        if nd_ok and mode == "subsonic":
            activity.log("Navidrome: syncing the playlist")
            out.update(await _sync_subsonic(ctx, pl["name"], ready))
    except Exception as e:  # noqa: BLE001
        out["navidrome_error"] = f"{type(e).__name__}: {e}"
        activity.log(f"Navidrome error: {out['navidrome_error']}")
    ctx.db.execute("UPDATE playlist_tracks SET status='delivered' WHERE playlist_id=? AND status='downloaded'", (playlist_id,))
    return out


async def _sync_subsonic(ctx, name: str, rows: list) -> dict:
    """Replace the Navidrome playlist `name` with these tracks, resolving song ids where unknown."""
    nd, ids, missing = ctx.navidrome, [], 0
    for r in rows:
        sid = r["nd_song_id"]
        if not sid:
            song = await nd.find_song(r["artist"], r["title"])
            sid = song.get("id") if song else None
            if sid:
                ctx.db.execute("UPDATE playlist_tracks SET nd_song_id=? WHERE id=?", (sid, r["id"]))
        if sid:
            ids.append(sid)
        else:
            missing += 1
    if not ids:
        return {"subsonic": None, "unresolved": missing}
    return {"subsonic": await nd.sync_playlist(name, ids), "unresolved": missing}
