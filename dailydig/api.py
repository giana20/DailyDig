"""FastAPI app: REST + SSE for the web UI, plus an LB-compatible ingest endpoint."""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import secrets
import re
from contextlib import asynccontextmanager

from croniter import croniter
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel

from . import __version__, activity, bandit, cleanup, evaluation, playlists, releases, scrobble, taste, trending
from .config import get_settings
from .context import Context
from .db import now
from .download import pipeline
from .download.backends import choose, get_backend
from .models import norm, track_key
from .runtime import Runtime

log = logging.getLogger("dailydig.api")
STATIC = os.path.join(os.path.dirname(__file__), "static")
ICON_PATHS = {"/icon.svg", "/favicon.ico"}
CONFIG_KEYS = {"size", "generators", "mode", "exploration", "cooldown_days", "pop_begin", "pop_end", "max_artist_plays",
               "include_library", "download", "jam_kinds", "days", "fresh_days", "use_ml", "one_per_artist", "lb_mode",
               "delivery", "taste_filter", "region", "genre", "artist", "artist_mbid", "library_ratio", "window_days",
               "min_plays", "dormant_days", "period", "seeds", "twins", "graph_seeds", "label_mates", "fresh_max",
               "deep_from"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    ctx = Context.create(settings)
    playlists.seed_playlists(ctx)
    rt = Runtime(ctx)
    await rt.start()
    app.state.ctx, app.state.rt = ctx, rt
    try:
        yield
    finally:
        await rt.stop()
        await ctx.close()


app = FastAPI(title="dailydig", version=__version__, lifespan=lifespan)


def C(request: Request) -> Context:
    return request.app.state.ctx


# ---- auth (optional single admin password; HTTP Basic, any username) -----------------------------
@app.middleware("http")
async def auth(request: Request, call_next):
    pw = get_settings().admin_password
    p = request.url.path
    if pw and not (p.startswith("/apis/") or p == "/api/health" or p in ICON_PATHS):
        hdr = request.headers.get("authorization", "")
        ok = False
        if hdr.lower().startswith("basic "):
            try:
                _, _, given = base64.b64decode(hdr[6:]).decode().partition(":")
                ok = secrets.compare_digest(given, pw)
            except Exception:  # noqa: BLE001
                ok = False
        if not ok:
            return JSONResponse({"detail": "auth required"}, status_code=401,
                                headers={"WWW-Authenticate": 'Basic realm="dailydig"'})
    return await call_next(request)


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(os.path.join(STATIC, "index.html"))


@app.get("/api/health")
async def health():
    return {"ok": True, "version": __version__}


@app.get("/icon.svg", include_in_schema=False)
@app.get("/favicon.ico", include_in_schema=False)
async def icon():
    return FileResponse(os.path.join(STATIC, "icon.svg"), media_type="image/svg+xml",
                        headers={"Cache-Control": "public, max-age=86400"})


# ---- status / system -----------------------------------------------------------------------------
def _rss_mb() -> float | None:
    try:
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        pass
    return None


@app.get("/api/status")
async def status(request: Request):
    ctx = C(request)
    s = ctx.settings
    return {
        "version": __version__, "user": s.lb_user, "region": s.region,
        "providers": [p.health() for p in ctx.providers.values()],
        "jobs": ctx.queue.counts(), "ranker": ctx.db.kv_get("ranker_stats"),
        "configured": {"listenbrainz_user": bool(s.lb_user), "lb_token": bool(s.lb_token),
                       "navidrome": ctx.navidrome.configured},
    }


@app.get("/api/system")
async def system(request: Request):
    ctx = C(request)
    dbp = ctx.settings.db_path
    return {"rss_mb": _rss_mb(), "db_mb": round(os.path.getsize(dbp) / 1e6, 2) if os.path.exists(dbp) else 0,
            "cache_entries": ctx.cache.size(), "jobs": ctx.queue.counts(), "recent_jobs": ctx.queue.recent(40),
            "bandit": bandit.precision(ctx.db), "ranker": ctx.db.kv_get("ranker_stats"),
            "plays": ctx.db.one("SELECT COUNT(*) n FROM play_events")["n"]}


@app.get("/api/jobs")
async def jobs(request: Request):
    return C(request).queue.recent(100)


# ---- activity panel: what every job is doing, and why things wait ---------------------------------
JOB_LABELS = {"build_playlist": "Build playlist", "download_track": "Download", "deliver_playlist": "Deliver playlist",
              "taste_sync": "Sync listens and stars", "train_ranker": "Train the ranker", "cleanup": "Cleanup",
              "charts_refresh": "Refresh charts", "release_calendar": "Release calendar",
              "eval_report": "Evaluation report", "scrobble_forward": "Forward a scrobble"}
LIVE_DL = "SELECT 1 FROM jobs j WHERE j.dedupe_key='dl:'||playlist_tracks.id AND j.state IN ('queued','running')"


def _describe_jobs(ctx: Context, rows: list) -> list[dict]:
    pls = {r["id"]: r["name"] for r in ctx.db.query("SELECT id, name FROM playlists")}
    payloads = {r["id"]: json.loads(r["payload"] or "{}") for r in rows}
    tids = [p.get("id") for r in rows if r["kind"] == "download_track" for p in [payloads[r["id"]]] if p.get("id")]
    tracks = {}
    if tids:
        tracks = {r["id"]: dict(r) for r in ctx.db.query(
            "SELECT id, playlist_id, artist, title, status, error, video_id, file_path FROM playlist_tracks"
            f" WHERE id IN ({','.join('?' * len(tids))})", tids)}
    out = []
    for r in rows:
        p = payloads[r["id"]]
        j = {k: r[k] for k in ("id", "kind", "state", "attempts", "max_attempts", "run_at", "created_at",
                               "updated_at", "lease_until", "error")}
        j["label"] = JOB_LABELS.get(r["kind"], r["kind"])
        j["progress"] = activity.parse(r["progress"])
        j["title"], j["playlist"], j["track"] = j["label"], None, None
        if r["kind"] == "download_track":
            t = tracks.get(p.get("id"))
            if t:
                j["track"] = t
                j["title"] = f"{t['artist']} - {t['title']}"
                j["playlist"] = pls.get(t["playlist_id"])
        elif "playlist_id" in p:
            j["playlist"] = pls.get(p["playlist_id"])
            j["title"] = f"{j['label']}: {j['playlist'] or '#' + str(p['playlist_id'])}"
            if p.get("waits"):
                j["waits"] = p["waits"]
        elif r["kind"] == "scrobble_forward":
            j["title"] = f"{j['label']} to {p.get('sink') or 'a sink'}"
        out.append(j)
    return out


@app.get("/api/activity")
async def activity_view(request: Request):
    ctx = C(request)
    q = lambda where, order, n: ctx.db.query(  # noqa: E731
        f"SELECT * FROM jobs WHERE {where} ORDER BY {order} LIMIT {int(n)}")
    queued_total = ctx.db.one("SELECT COUNT(*) n FROM jobs WHERE state='queued'")["n"]
    pls = {r["id"]: r["name"] for r in ctx.db.query("SELECT id, name FROM playlists")}
    # tracks that claim to be in flight but have no download job behind them: they will never move by themselves
    orphans = [dict(r) | {"playlist": pls.get(r["playlist_id"])} for r in ctx.db.query(
        "SELECT id, playlist_id, artist, title, status, error FROM playlist_tracks "
        f"WHERE status IN ('pending','downloading','approved') AND NOT EXISTS ({LIVE_DL}) ORDER BY id LIMIT 200")]
    return {
        "now": now(), "workers": ctx.settings.workers, "dl_concurrency": ctx.settings.dl_concurrency,
        "auto_download": ctx.settings.auto_download,
        "counts": ctx.queue.counts(),
        "tracks": {r["status"]: r["n"] for r in ctx.db.query(
            "SELECT status, COUNT(*) n FROM playlist_tracks WHERE status!='retired' GROUP BY status")},
        "running": _describe_jobs(ctx, q("state='running'", "updated_at", 50)),
        "queued": _describe_jobs(ctx, q("state='queued'", "run_at, id", 150)),
        "queued_total": queued_total,
        "failed": _describe_jobs(ctx, q("state='failed'", "updated_at DESC", 15)),
        "done": _describe_jobs(ctx, q("state='done'", "updated_at DESC", 15)),
        "orphans": orphans,
    }


@app.get("/api/jobs/{jid}")
async def job_detail(jid: int, request: Request):
    ctx = C(request)
    r = ctx.db.one("SELECT * FROM jobs WHERE id=?", (jid,))
    if not r:
        raise HTTPException(404, "job not found")
    out = _describe_jobs(ctx, [r])[0]
    out["payload"] = json.loads(r["payload"] or "{}")
    out["result"] = activity.parse(r["result"])
    return out


@app.post("/api/sync")
async def sync(request: Request):
    return {"queued": C(request).queue.enqueue("taste_sync", {}, dedupe_key="sys:taste_sync")}


@app.post("/api/ranker/train")
async def train(request: Request):
    return {"queued": C(request).queue.enqueue("train_ranker", {}, dedupe_key="sys:train_ranker")}


# ---- playlists -------------------------------------------------------------------------------------
def _pl_out(ctx, r) -> dict:
    counts = {x["status"]: x["n"] for x in ctx.db.query(
        "SELECT status, COUNT(*) n FROM playlist_tracks WHERE playlist_id=? AND status!='retired' GROUP BY status", (r["id"],))}
    cfg = json.loads(r["config_json"] or "{}")
    is_mix = cfg.get("source") == "mix"
    label = ctx.db.kv_get(f"mix_label:{cfg['mix_index']}") if is_mix else None
    mix = (ctx.db.kv_get(f"mix_info:{cfg['mix_index']}") or {"label": label}) if is_mix else None
    return {"id": r["id"], "kind": r["kind"], "name": r["name"], "enabled": bool(r["enabled"]), "cron": r["schedule_cron"],
            "config": cfg, "last_run": r["last_run"], "next_run": r["next_run"], "counts": counts,
            "label": label, "delivery": playlists.delivery_mode(cfg),
            "description": playlists.describe(r["kind"], cfg, mix)}


@app.get("/api/playlists")
async def list_playlists(request: Request):
    ctx = C(request)
    return [_pl_out(ctx, r) for r in ctx.db.query("SELECT * FROM playlists ORDER BY id")]


class PlaylistPatch(BaseModel):
    enabled: bool | None = None
    schedule_cron: str | None = None
    config: dict | None = None


@app.patch("/api/playlists/{pid}")
async def patch_playlist(pid: int, body: PlaylistPatch, request: Request):
    ctx = C(request)
    r = ctx.db.one("SELECT * FROM playlists WHERE id=?", (pid,))
    if not r:
        raise HTTPException(404, "no such playlist")
    if body.enabled is not None:
        ctx.db.execute("UPDATE playlists SET enabled=? WHERE id=?", (1 if body.enabled else 0, pid))
    if body.schedule_cron is not None:
        if not croniter.is_valid(body.schedule_cron):
            raise HTTPException(422, "invalid cron expression")
        ctx.db.execute("UPDATE playlists SET schedule_cron=?, next_run=? WHERE id=?",
                       (body.schedule_cron, playlists.next_run(body.schedule_cron), pid))
    if body.config:
        cfg = json.loads(r["config_json"] or "{}")
        bad = set(body.config) - CONFIG_KEYS
        if bad:
            raise HTTPException(422, f"unknown config keys: {sorted(bad)}")
        if "size" in body.config and not (1 <= int(body.config["size"]) <= 200):
            raise HTTPException(422, "size must be 1..200")
        cfg.update(body.config)
        ctx.db.execute("UPDATE playlists SET config_json=? WHERE id=?", (json.dumps(cfg), pid))
    return _pl_out(ctx, ctx.db.one("SELECT * FROM playlists WHERE id=?", (pid,)))


@app.post("/api/playlists/{pid}/build")
async def build_now(pid: int, request: Request):
    ctx = C(request)
    if not ctx.db.one("SELECT 1 FROM playlists WHERE id=?", (pid,)):
        raise HTTPException(404, "no such playlist")
    jid = ctx.queue.enqueue("build_playlist", {"playlist_id": pid}, dedupe_key=f"build:{pid}", max_attempts=2)
    return {"queued": jid, "note": None if jid else "a build is already queued or running"}


@app.get("/api/playlists/{pid}/tracks")
async def playlist_tracks(pid: int, request: Request):
    return playlists.tracks_view(C(request), pid)


def _building(ctx) -> set[int]:
    return {r["pid"] for r in ctx.db.query(
        "SELECT json_extract(payload,'$.playlist_id') pid FROM jobs "
        "WHERE kind='build_playlist' AND state IN ('queued','running')")}


@app.get("/api/overview")
async def overview(request: Request):
    """Every playlist with its tracks folded into ready / working / unsure / failed / gone."""
    ctx = C(request)
    counts, building = playlists.state_counts(ctx), _building(ctx)
    out = []
    for r in ctx.db.query("SELECT * FROM playlists ORDER BY id"):
        p = _pl_out(ctx, r)
        p["states"] = counts.get(r["id"], dict.fromkeys(playlists.STATES, 0))
        p["total"] = sum(p["states"].values())
        p["building"] = r["id"] in building
        out.append(p)
    return out


@app.post("/api/playlists/{pid}/retry_failed")
async def retry_failed(pid: int, request: Request):
    ctx = C(request)
    ids = [r["id"] for r in ctx.db.query(
        "SELECT id FROM playlist_tracks WHERE playlist_id=? AND status='failed'", (pid,))]
    for tid in ids:
        ctx.db.execute("UPDATE playlist_tracks SET status='pending', error=NULL, video_id=NULL, match_json=NULL "
                       "WHERE id=? AND status='failed'", (tid,))
        ctx.queue.enqueue("download_track", {"id": tid}, dedupe_key=f"dl:{tid}", max_attempts=2)
    return {"retried": len(ids)}


# ---- tracks / feedback -----------------------------------------------------------------------------------
@app.post("/api/tracks/{tid}/approve")
async def approve(tid: int, request: Request, video_id: str | None = None):
    if not pipeline.approve(C(request), tid, video_id):
        raise HTTPException(404, "track not found or no video to approve")
    return {"ok": True}


@app.post("/api/tracks/{tid}/retry")
async def retry(tid: int, request: Request):
    ctx = C(request)
    n = ctx.db.execute("UPDATE playlist_tracks SET status='pending', error=NULL, video_id=NULL, match_json=NULL "
                       "WHERE id=? AND status IN ('failed','review')", (tid,))
    if not n:   # stuck "in flight" with no download job behind it (activity orphans): keep its match, just requeue
        n = len(ctx.db.query("SELECT id FROM playlist_tracks WHERE id=? AND status IN ('pending','downloading','approved')"
                             f" AND NOT EXISTS ({LIVE_DL})", (tid,)))
    if not n:
        raise HTTPException(404, "track not found or not retryable")
    ctx.queue.enqueue("download_track", {"id": tid}, dedupe_key=f"dl:{tid}", max_attempts=2)
    return {"ok": True}


@app.post("/api/tracks/{tid}/promote")
async def promote(tid: int, request: Request):
    new = cleanup.promote(C(request), tid)
    if not new:
        raise HTTPException(404, "track has no file in the discovery folder")
    return {"path": new}


class Feedback(BaseModel):
    action: str                  # like | dislike | block_artist | unblock_artist
    track_id: int | None = None
    artist: str | None = None


@app.post("/api/feedback")
async def feedback(body: Feedback, request: Request):
    ctx = C(request)
    user = ctx.settings.lb_user or "me"
    row = ctx.db.one("SELECT * FROM playlist_tracks WHERE id=?", (body.track_id,)) if body.track_id else None
    if body.action in ("like", "dislike") and row:
        ctx.db.execute("INSERT INTO feedback(user,target_type,target_id,action,context_json,created_at) VALUES(?,?,?,?,?,?)",
                       (user, "track", row["track_key"], "star" if body.action == "like" else "dislike", "{}", now()))
        if row["recording_mbid"]:
            try:
                await ctx.lb.submit_feedback(row["recording_mbid"], 1 if body.action == "like" else -1)
            except Exception:  # noqa: BLE001 - feedback sync is best effort
                pass
        if body.action == "dislike":
            ctx.db.execute("UPDATE playlist_tracks SET status='retired' WHERE id=? AND status IN ('pending','review','failed')", (row["id"],))
        return {"ok": True}
    if body.action in ("block_artist", "unblock_artist"):
        artist = body.artist or (row["artist"] if row else None)
        if not artist:
            raise HTTPException(422, "artist or track_id required")
        if body.action == "block_artist":
            ctx.db.execute("INSERT INTO feedback(user,target_type,target_id,action,context_json,created_at) VALUES(?,?,?,?,?,?)",
                           (user, "artist", norm(artist), "block", "{}", now()))
        else:
            ctx.db.execute("DELETE FROM feedback WHERE user=? AND target_type='artist' AND target_id=? AND action='block'",
                           (user, norm(artist)))
        return {"ok": True}
    raise HTTPException(422, "unknown action")


# ---- providers / downloader / taste -----------------------------------------------------------------------
@app.get("/api/providers")
async def providers(request: Request):
    return [p.health() for p in C(request).providers.values()]


class ProviderPatch(BaseModel):
    enabled: bool


@app.patch("/api/providers/{name}")
async def patch_provider(name: str, body: ProviderPatch, request: Request):
    ctx = C(request)
    if name not in ctx.providers:
        raise HTTPException(404, "unknown provider")
    ctx.providers[name].enabled = body.enabled
    ctx.db.kv_set("providers_disabled", [n for n, p in ctx.providers.items() if not p.enabled])
    return ctx.providers[name].health()


@app.get("/api/downloader")
async def downloader(request: Request):
    ctx = C(request)
    s = ctx.settings
    be = get_backend(ctx)
    review = ctx.db.query("SELECT id,title,artist,status,error,video_id FROM playlist_tracks "
                          "WHERE status IN ('review','failed') ORDER BY id DESC LIMIT 100")
    return {"backend": choose(s), "backend_health": await be.health(),
            "format": s.audio_format, "path_template": s.path_template, "concurrency": s.dl_concurrency,
            "lyrics": s.fetch_lyrics, "replaygain": s.replaygain,
            "navidrome": {"configured": ctx.navidrome.configured,
                          "ok": await ctx.navidrome.ping() if ctx.navidrome.configured else None},
            "discovery_dir": s.discovery_dir, "playlists_dir": s.playlists_dir,
            "expire_days": s.expire_days, "review": [dict(r) for r in review],
            "always_review": pipeline.always_review(ctx), "cookies": cookie_status(ctx)}

@app.get("/api/taste")
async def taste_view(request: Request):
    ctx = C(request)
    p = await taste.load_profile(ctx)
    from .generators import profile_tags
    tags = {}
    try:
        tags = await profile_tags(ctx, p) if ctx.mb.enabled else {}
    except Exception:  # noqa: BLE001
        pass
    blocked = [r["target_id"] for r in ctx.db.query("SELECT target_id FROM feedback WHERE target_type='artist' AND action='block'")]
    return {"plays": p.total_plays, "seeds": p.seeds[:20],
            "tags": sorted(tags.items(), key=lambda x: -x[1])[:15], "blocked_artists": blocked,
            "seen_ledger": ctx.db.one("SELECT COUNT(*) n FROM seen_ledger")["n"]}


# ---- events (SSE) ------------------------------------------------------------------------------------------
@app.get("/api/events")
async def events(request: Request):
    ctx = C(request)

    async def gen():
        last = None
        while not await request.is_disconnected():
            snap = {"jobs": ctx.queue.counts(),
                    "tracks": {r["status"]: r["n"] for r in ctx.db.query(
                        "SELECT status, COUNT(*) n FROM playlist_tracks WHERE status!='retired' GROUP BY status")},
                    "stuck": ctx.db.one("SELECT COUNT(*) n FROM playlist_tracks WHERE status IN "
                                        f"('downloading','approved') AND NOT EXISTS ({LIVE_DL})")["n"]}
            if snap != last:
                yield f"data: {json.dumps(snap)}\n\n"
                last = snap
            else:
                yield ": keepalive\n\n"
            await asyncio.sleep(2)
    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


# ---- ListenBrainz-compatible ingest (point Navidrome at http://dailydig:8090/apis/listenbrainz) ---------------
def _ingest_ok(ctx: Context, request: Request) -> bool:
    given = request.headers.get("authorization", "").removeprefix("Token ").strip()
    s = ctx.settings
    allowed = [t for t in (s.ingest_token, s.lb_token) if t]
    return bool(given) and any(secrets.compare_digest(given, t) for t in allowed) if allowed else True


@app.get("/apis/listenbrainz/1/validate-token")
async def validate_token(request: Request):
    ctx = C(request)
    if not _ingest_ok(ctx, request):
        return JSONResponse({"code": 401, "message": "Invalid token", "valid": False}, status_code=200)
    return {"code": 200, "message": "Token valid.", "valid": True, "user_name": ctx.settings.lb_user or "me"}


@app.post("/apis/listenbrainz/1/submit-listens")
async def submit_listens(request: Request):
    ctx = C(request)
    if not _ingest_ok(ctx, request):
        raise HTTPException(401, "Invalid token")
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(400, "Invalid JSON") from None
    res = scrobble.ingest(ctx, body)      # local copy first; every sink gets its own retried job
    return {"status": "ok", **res}


# ---- YouTube cookies (for yt-dlp) ---------------------------------------------------------------
def cookie_status(ctx: Context) -> dict:
    p = ctx.settings.cookies_path
    if not os.path.exists(p):
        return {"present": False}
    n = yt = 0
    with open(p, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if len(line.rstrip("\n").split("\t")) == 7:
                n += 1
                yt += "youtube.com" in line
    return {"present": True, "cookies": n, "youtube": yt, "updated_at": os.path.getmtime(p)}


class CookiesBody(BaseModel):
    content: str


@app.get("/api/cookies")
async def get_cookies(request: Request):
    return cookie_status(C(request))


@app.put("/api/cookies")
async def put_cookies(body: CookiesBody, request: Request):
    ctx = C(request)
    text = body.content.replace("\r\n", "\n").replace("\r", "\n")
    if len(text) > 2_000_000:
        raise HTTPException(413, "file too large")
    rows = [l for l in text.split("\n") if len(l.split("\t")) == 7]
    if not any("youtube.com" in l for l in rows):
        raise HTTPException(422, "not a Netscape cookies.txt with youtube.com cookies "
                                 "(expected 7 tab-separated columns per line)")
    first = text.lstrip().split("\n", 1)[0]
    if not re.match(r"#\s*(Netscape )?HTTP Cookie File", first):
        text = "# Netscape HTTP Cookie File\n" + text
    p = ctx.settings.cookies_path
    os.makedirs(os.path.dirname(p), exist_ok=True)
    fd = os.open(p + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(text)
    os.replace(p + ".tmp", p)
    return cookie_status(ctx)


@app.delete("/api/cookies")
async def delete_cookies(request: Request):
    p = C(request).settings.cookies_path
    if os.path.exists(p):
        os.remove(p)
    return {"present": False}

@app.get("/api/tracks/{tid}/candidates")
async def track_candidates(tid: int, request: Request, q: str | None = None):
    try:
        info = await pipeline.review_info(C(request), tid, q)
    except Exception as e:  # noqa: BLE001 - YTM is unofficial; surface the reason to the popup
        raise HTTPException(502, f"search failed: {e}")
    if not info:
        raise HTTPException(404, "track not found")
    return info


class DownloaderPatch(BaseModel):
    always_review: bool | None = None


@app.patch("/api/downloader/settings")
async def patch_downloader(body: DownloaderPatch, request: Request):
    ctx = C(request)
    if body.always_review is not None:
        ctx.db.kv_set("always_review", body.always_review)
    return {"always_review": pipeline.always_review(ctx)}

# ---- trending ----------------------------------------------------------------------------------------------
@app.get("/api/trending")
async def trending_view(request: Request, region: str | None = None):
    ctx = C(request)
    c = trending.chart(ctx, region)
    for e in c["entries"]:
        e["momentum"] = trending.momentum_label(e)
    return {**c, "regions": trending.regions(ctx), "refreshed_at": ctx.db.kv_get("charts_refreshed_at"),
            "disabled_sources": sorted(trending.disabled_sources(ctx)), "all_sources": list(trending.SOURCES),
            "viral": trending.viral(ctx, region, 20)}


@app.post("/api/trending/refresh")
async def trending_refresh(request: Request):
    return {"queued": C(request).queue.enqueue("charts_refresh", {}, dedupe_key="sys:charts_refresh")}


class SourceToggle(BaseModel):
    source: str
    enabled: bool


@app.patch("/api/trending/sources")
async def trending_sources(body: SourceToggle, request: Request):
    ctx = C(request)
    if body.source not in trending.SOURCES:
        raise HTTPException(404, "unknown chart source")
    off = trending.disabled_sources(ctx)
    off = off - {body.source} if body.enabled else off | {body.source}
    ctx.db.kv_set("charts_disabled", sorted(off))
    return {"disabled_sources": sorted(off)}


# ---- on-demand radio + genre radars ----------------------------------------------------------------------------
class RadioBody(BaseModel):
    artist: str
    lb_mode: str = "medium"          # easy | medium | hard
    pop_begin: int = 0
    pop_end: int = 100
    size: int = 30
    download: bool = True


@app.post("/api/radio")
async def artist_radio(body: RadioBody, request: Request):
    ctx = C(request)
    if not body.artist.strip():
        raise HTTPException(422, "artist required")
    if body.lb_mode not in ("easy", "medium", "hard") or not (0 <= body.pop_begin < body.pop_end <= 100) \
            or not (1 <= body.size <= 100):
        raise HTTPException(422, "lb_mode easy|medium|hard, 0 <= pop_begin < pop_end <= 100, size 1..100")
    pl = ctx.db.one("SELECT * FROM playlists WHERE kind='artist_radio'")
    cfg = {**json.loads(pl["config_json"] or "{}"), "artist": body.artist.strip(), "artist_mbid": None,
           "lb_mode": body.lb_mode, "pop_begin": body.pop_begin, "pop_end": body.pop_end, "size": body.size,
           "download": body.download}
    ctx.db.execute("UPDATE playlists SET config_json=? WHERE id=?", (json.dumps(cfg), pl["id"]))
    jid = ctx.queue.enqueue("build_playlist", {"playlist_id": pl["id"]}, dedupe_key=f"build:{pl['id']}", max_attempts=2)
    return {"playlist_id": pl["id"], "queued": jid}


class GenreBody(BaseModel):
    genre: str


@app.get("/api/genres")
async def genres(request: Request):
    ctx = C(request)
    return [_pl_out(ctx, r) for r in ctx.db.query("SELECT * FROM playlists WHERE kind LIKE 'genre:%' ORDER BY id")]


@app.post("/api/genres")
async def add_genre(body: GenreBody, request: Request):
    g = body.genre.strip().lower()
    if not g or len(g) > 60:
        raise HTTPException(422, "genre required (max 60 chars)")
    ctx = C(request)
    pid = playlists.add_genre_radar(ctx, g)
    ctx.queue.enqueue("build_playlist", {"playlist_id": pid}, dedupe_key=f"build:{pid}", max_attempts=2)
    return _pl_out(ctx, ctx.db.one("SELECT * FROM playlists WHERE id=?", (pid,)))


@app.delete("/api/genres/{genre}")
async def delete_genre(genre: str, request: Request):
    ctx = C(request)
    r = ctx.db.one("SELECT id FROM playlists WHERE kind=?", (f"genre:{genre.strip().lower()}",))
    if not r:
        raise HTTPException(404, "no such genre radar")
    ctx.db.execute("UPDATE playlist_tracks SET status='retired' WHERE playlist_id=? AND status NOT IN ('promoted','retired')",
                   (r["id"],))
    ctx.db.execute("DELETE FROM playlists WHERE id=?", (r["id"],))
    return {"ok": True}


# ---- scrobblers --------------------------------------------------------------------------------------------------
@app.get("/api/scrobblers")
async def scrobblers(request: Request):
    ctx = C(request)
    base = str(request.base_url).rstrip("/")
    return {"sinks": [{**scrobble.public_sink(s), "ready": scrobble.sink_ready(ctx, s)} for s in scrobble.get_sinks(ctx)],
            "stats": ctx.db.kv_get("scrobble_stats", {}), "now_playing": ctx.db.kv_get("now_playing"),
            "ingest_url": f"{base}/apis/listenbrainz", "ingest_token_set": bool(ctx.settings.ingest_token),
            "lb_token_env": bool(ctx.settings.lb_token),
            "pending": ctx.db.one("SELECT COUNT(*) n FROM jobs WHERE kind='scrobble_forward' AND state IN ('queued','running')")["n"],
            "skips_30d": ctx.db.one("SELECT COUNT(*) n FROM play_events WHERE outcome='skipped' AND played_at>?",
                                    (int(now() - 30 * 86400),))["n"]}


class SinkBody(BaseModel):
    id: str | None = None
    name: str | None = None
    type: str
    url: str | None = None
    token: str | None = None
    api_key: str | None = None
    api_secret: str | None = None
    enabled: bool | None = None
    use_env_token: bool | None = None


@app.post("/api/scrobblers")
async def save_scrobbler(body: SinkBody, request: Request):
    try:
        s = scrobble.save_sink(C(request), body.model_dump())
    except ValueError as e:
        raise HTTPException(422, str(e)) from None
    return scrobble.public_sink(s)


@app.delete("/api/scrobblers/{sid}")
async def delete_scrobbler(sid: str, request: Request):
    if not scrobble.delete_sink(C(request), sid):
        raise HTTPException(404, "no such sink")
    return {"ok": True}


@app.get("/api/scrobblers/{sid}/lastfm/connect")
async def lastfm_connect(sid: str, request: Request):
    sink = next((s for s in scrobble.get_sinks(C(request)) if s["id"] == sid and s["type"] == "lastfm"), None)
    if not sink or not (sink.get("api_key") and sink.get("api_secret")):
        raise HTTPException(422, "save the Last.fm API key and secret first")
    cb = str(request.base_url).rstrip("/") + f"/api/scrobblers/lastfm/callback?sink={sid}"
    return {"url": scrobble.lastfm_auth_url(sink, cb)}


@app.get("/api/scrobblers/lastfm/callback", include_in_schema=False)
async def lastfm_callback(request: Request, sink: str, token: str):
    try:
        await scrobble.lastfm_finish_auth(C(request), sink, token)
    except ValueError as e:
        return RedirectResponse(f"/#scrobblers?error={str(e)[:120]}")
    return RedirectResponse("/#scrobblers")


# ---- evaluation / releases -----------------------------------------------------------------------------------------
@app.get("/api/eval")
async def eval_view(request: Request):
    ctx = C(request)
    return {"reports": evaluation.reports(ctx), "current": evaluation.compute(ctx)}


@app.post("/api/eval/run")
async def eval_run(request: Request):
    return {"queued": C(request).queue.enqueue("eval_report", {}, dedupe_key="sys:eval_report")}


@app.get("/api/releases/upcoming")
async def upcoming_releases(request: Request):
    return releases.upcoming(C(request))
