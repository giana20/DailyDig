"""Playlist engine: definitions (the matrix), candidate -> filter -> score -> assemble -> persist.

Three build paths:
- discovery (default): generators -> merge -> Tier A/B -> filters -> bandit quotas -> MMR assemble
- history (cfg.source == "history"): your own plays (On Repeat, Repeat Rewind, Time Capsule, Replay, Rediscover)
- mix (cfg.source == "mix"): Daily Mix N = one genre cluster of your top artists, ~70% library + ~30% discovery

Delivery: "m3u8" (files DailyDig downloaded) or "subsonic" (a Navidrome playlist by song id, needed whenever the
playlist contains tracks that were already in your library).
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import random
import uuid
from datetime import date, datetime

from croniter import croniter

from . import activity, bandit
from .db import now
from .generators import JUNK_TAGS, run_generators
from .learning import load_ranker
from .models import Candidate, norm
from .ranker import Scored, apply_final, features_json, merge, tier_a
from .taste import Profile, load_profile

log = logging.getLogger("dailydig.playlists")
PERMANENT = 9e12
NOT_SKIPPED = "COALESCE(outcome,'completed')!='skipped'"
MAX_MIXES = 6

_DISC = {"include_library": False, "download": True, "max_artist_plays": None}
DEFAULTS: list[dict] = [
    # --- discovery --------------------------------------------------------------------------------
    {"kind": "daily_dig", "name": "Daily Dig", "cron": "0 5 * * *", "enabled": True, "config": {
        "size": 25, "generators": ["lb_radio", "lb_jams", "ytm_radio", "deezer_2hop", "taste_twins"],
        "mode": "balanced", "exploration": 0.2, "cooldown_days": 14, "pop_begin": 0, "pop_end": 60,
        "max_artist_plays": 40, "include_library": False, "download": True, "jam_kinds": ["daily-jams", "weekly-jams"]}},
    {"kind": "discover_weekly", "name": "Discover Weekly", "cron": "0 4 * * 1", "enabled": True, "config": {
        "size": 30, "generators": ["lb_jams", "lb_radio", "deezer_2hop", "taste_twins", "tag_vector"],
        "mode": "deeper", "exploration": 0.25, "cooldown_days": None, "pop_begin": 0, "pop_end": 45,
        "max_artist_plays": 8, "include_library": False, "download": True, "jam_kinds": ["weekly-exploration"]}},
    {"kind": "release_radar", "name": "Release Radar", "cron": "0 6 * * 5", "enabled": True, "config": {
        "size": 30, "generators": ["fresh"], "mode": "balanced", "exploration": 0.0, "cooldown_days": None,
        "include_library": False, "download": True, "fresh_days": 30, "max_artist_plays": None}},
    {"kind": "on_repeat", "name": "On Repeat", "cron": "30 5 * * *", "enabled": False, "config": {
        "size": 50, "source": "history", "history": "on_repeat", "days": 30, "download": False,
        "delivery": "subsonic"}},
    # --- v1 matrix: download-heavy ones start disabled; switch them on in Playlists ------------------
    {"kind": "fresh_finds", "name": "Fresh Finds", "cron": "0 6 * * 3", "enabled": False, "config": {
        **_DISC, "size": 20, "generators": ["fresh_finds"], "mode": "deeper", "exploration": 0.0,
        "cooldown_days": None, "fresh_days": 14, "pop_end": 40}},
    *[{"kind": f"daily_mix_{i}", "name": f"Daily Mix {i}", "cron": "15 5 * * *", "enabled": False, "config": {
        "size": 50, "source": "mix", "mix_index": i, "library_ratio": 0.7, "mode": "balanced", "exploration": 0.2,
        "cooldown_days": 30, "pop_begin": 0, "pop_end": 80, "download": True, "delivery": "subsonic",
        "generators": ["lb_radio", "deezer_2hop"]}} for i in range(1, MAX_MIXES + 1)],
    {"kind": "repeat_rewind", "name": "Repeat Rewind", "cron": "0 5 * * 0", "enabled": True, "config": {
        "size": 50, "source": "history", "history": "repeat_rewind", "min_plays": 3, "download": False,
        "delivery": "subsonic"}},
    {"kind": "time_capsule", "name": "Time Capsule", "cron": "0 5 1 */3 *", "enabled": True, "config": {
        "size": 50, "source": "history", "history": "time_capsule", "window_days": 45, "download": False,
        "delivery": "subsonic"}},
    {"kind": "replay_month", "name": "Replay · Last Month", "cron": "0 6 1 * *", "enabled": True, "config": {
        "size": 50, "source": "history", "history": "replay", "period": "month", "download": False,
        "delivery": "subsonic"}},
    {"kind": "replay_year", "name": "Replay · This Year", "cron": "0 6 1 * *", "enabled": True, "config": {
        "size": 100, "source": "history", "history": "replay", "period": "year", "download": False,
        "delivery": "subsonic"}},
    {"kind": "rediscover", "name": "Rediscover", "cron": "30 5 * * 0", "enabled": True, "config": {
        "size": 30, "source": "history", "history": "rediscover", "dormant_days": 365, "min_plays": 2,
        "download": False, "delivery": "subsonic"}},
    {"kind": "trending_now", "name": "Trending Now", "cron": "0 7 * * *", "enabled": False, "config": {
        **_DISC, "size": 30, "generators": ["trending"], "mode": "safer", "exploration": 0.0, "cooldown_days": 7,
        "one_per_artist": False, "use_ml": False}},
    {"kind": "trending_for_you", "name": "Trending For You", "cron": "10 7 * * *", "enabled": False, "config": {
        **_DISC, "size": 25, "generators": ["trending"], "taste_filter": True, "mode": "balanced",
        "exploration": 0.0, "cooldown_days": 14}},
    {"kind": "viral_radar", "name": "Viral Radar", "cron": "20 7 * * *", "enabled": False, "config": {
        **_DISC, "size": 20, "generators": ["viral"], "mode": "safer", "exploration": 0.0, "cooldown_days": 14,
        "use_ml": False}},
    {"kind": "taste_twin_gems", "name": "Taste-Twin Gems", "cron": "0 5 * * 4", "enabled": False, "config": {
        **_DISC, "size": 25, "generators": ["taste_twins"], "twins": 15, "mode": "deeper", "exploration": 0.0,
        "cooldown_days": None, "max_artist_plays": 5}},
    {"kind": "label_scene", "name": "Label & Scene", "cron": "0 5 * * 2", "enabled": False, "config": {
        **_DISC, "size": 20, "generators": ["graph_edges"], "mode": "deeper", "exploration": 0.0,
        "cooldown_days": None, "max_artist_plays": 5}},
    {"kind": "deep_cuts", "name": "Deep Cuts", "cron": "0 5 * * 6", "enabled": False, "config": {
        **_DISC, "size": 25, "generators": ["deep_cuts"], "mode": "safer", "exploration": 0.0,
        "cooldown_days": None, "seeds": 25}},
    # on demand only (POST /api/radio); the yearly cron never matters because it stays disabled
    {"kind": "artist_radio", "name": "Artist Radio", "cron": "0 0 1 1 *", "enabled": False, "config": {
        **_DISC, "size": 30, "generators": ["artist_radio"], "mode": "balanced", "exploration": 0.0,
        "cooldown_days": 7, "artist": "", "lb_mode": "medium", "pop_begin": 0, "pop_end": 100}},
]
GENRE_RADAR_CRON = "0 6 * * 0"

# One-line pitch per kind, shown in the UI. Kept out of DEFAULTS/config so existing DBs get them too.
DESCRIPTIONS: dict[str, str] = {
    "daily_dig": "Your daily shovel into the unknown: fresh picks every morning, tuned by what you actually play.",
    "discover_weekly": "The weekly deeper dig: lesser-known tracks from further down the rabbit hole, never repeated.",
    "release_radar": "Friday's new-music drop: the latest releases from the artists you already love.",
    "on_repeat": "The songs you can't stop playing right now: your heaviest rotation of the last 30 days.",
    "fresh_finds": "Brand-new releases from artists you've never heard, but probably should.",
    "repeat_rewind": "Remember these? Your old obsessions from a few months back that have gone quiet.",
    "time_capsule": "What you were playing this time last year, sealed and delivered every season.",
    "replay_month": "Last month's soundtrack: your most-played songs, ranked.",
    "replay_year": "Your year so far in 100 songs, counted play by play.",
    "rediscover": "Forgotten favourites you haven't touched in a year, plus library tracks you never pressed play on.",
    "trending_now": "What the world is streaming today: Spotify, Apple Music, YouTube Music and Deezer charts in one.",
    "trending_for_you": "The charts through your filter: only the hits you might actually like.",
    "viral_radar": "Climbing fast: the songs shooting up the charts before everyone knows them.",
    "taste_twin_gems": "Hidden gems from the listeners whose taste is scarily close to yours.",
    "label_scene": "Six degrees of your favourite artists: side projects, collaborators and label-mates.",
    "deep_cuts": "Beyond the greatest hits: album tracks and B-sides from the artists you love.",
    "artist_radio": "One artist, one rabbit hole: start it from Artist radio and choose how obscure it gets.",
}


_ORDINALS = ["", "", "second", "third", "fourth", "fifth", "sixth"]


def _names(names: list[str], total: int) -> str:
    if total > len(names):
        return ", ".join(names) + " and more"
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def describe_mix(index: int, label: str | None = None, artists: list[str] | None = None,
                 n_artists: int | None = None) -> str:
    """Daily Mix N = the N-th biggest taste cluster; once built, name its genre and lead artists."""
    tail = "plus a few new faces that fit right in."
    if label and artists:
        others = [a for a in artists if a.lower() != label.lower()]
        total = n_artists or len(artists)
        if len(others) == len(artists):                         # label is a genre tag
            return f"Your {label} side: {_names(artists[:3], total)}, {tail}"
        if others:                                              # untagged cluster: labelled by its lead artist
            return f"Everything orbiting {label}: {_names(others[:3], total - 1)}, {tail}"
        return f"All about {label}: deep in their catalogue, {tail}"
    if label:                                                   # built before artists were recorded
        return f"Your {label} side on loop: mostly songs you know, {tail}"
    which = "Your main sound" if index <= 1 else f"Your {_ORDINALS[min(index, 6)]} biggest taste cluster"
    return f"{which} on loop: mostly songs you know, {tail} Its genre and artists are picked on the first build."


def describe(kind: str, cfg: dict | None = None, mix: dict | None = None) -> str:
    if kind.startswith("genre:"):
        g = (cfg or {}).get("genre") or kind.split(":", 1)[1]
        return f"Your weekly {g} fix: new and classic {g} picks that fit the rest of your taste."
    if kind.startswith("daily_mix_"):
        m = mix or {}
        return describe_mix(int((cfg or {}).get("mix_index") or kind.rsplit("_", 1)[1]),
                            m.get("label"), m.get("artists"), m.get("n_artists"))
    return DESCRIPTIONS.get(kind, "")


def next_run(cron: str, base: float | None = None) -> float:
    return croniter(cron, datetime.fromtimestamp(base or now())).get_next(float)


def seed_playlists(ctx) -> None:
    """Insert any playlist kind that does not exist yet (new kinds appear on upgrade; edits are kept)."""
    for d in DEFAULTS:
        ctx.db.execute(
            "INSERT OR IGNORE INTO playlists(kind,name,config_json,schedule_cron,enabled,next_run) VALUES(?,?,?,?,?,?)",
            (d["kind"], d["name"], json.dumps(d["config"]), d["cron"], 1 if d["enabled"] else 0, next_run(d["cron"])))


def delivery_mode(cfg: dict) -> str:
    return cfg.get("delivery") or ("subsonic" if cfg.get("source") in ("history", "mix") else "m3u8")


def add_genre_radar(ctx, genre: str) -> int:
    genre = genre.strip().lower()
    cfg = {**_DISC, "size": 25, "generators": ["genre_radio"], "genre": genre, "mode": "balanced",
           "exploration": 0.0, "cooldown_days": 30, "pop_begin": 0, "pop_end": 70}
    ctx.db.execute(
        "INSERT OR IGNORE INTO playlists(kind,name,config_json,schedule_cron,enabled,next_run) VALUES(?,?,?,?,1,?)",
        (f"genre:{genre}", f"Genre Radar · {genre}", json.dumps(cfg), GENRE_RADAR_CRON, next_run(GENRE_RADAR_CRON)))
    return ctx.db.one("SELECT id FROM playlists WHERE kind=?", (f"genre:{genre}",))["id"]


# --------------------------------------------------------------------------------------
def filter_candidates(ctx, scored: list[Scored], profile: Profile, cfg: dict) -> list[Scored]:
    cooldown = cfg.get("cooldown_days", 14)
    max_plays = cfg.get("max_artist_plays")
    t = now()
    ledger = {r["track_key"]: r["cooldown_until"] for r in ctx.db.query(
        "SELECT track_key, cooldown_until FROM seen_ledger WHERE user=? AND cooldown_until>?", (profile.user, t))}
    out = []
    for s in scored:
        c = s.cand
        if not c.title or not c.artist:
            continue
        if norm(c.artist) in profile.blocked_artists or (c.artist_mbid and c.artist_mbid in profile.blocked_artists):
            continue
        if c.key in profile.blocked_keys or f"n:{norm(c.artist)}|{norm(c.title)}" in profile.blocked_keys:
            continue
        if ledger.get(c.key):
            continue
        if profile.was_played_within(c.key, c.artist, c.title, cooldown if cooldown is not None else None):
            continue
        if max_plays is not None and profile.plays_for(c.artist, c.artist_mbid) > max_plays:
            continue
        out.append(s)
    return out


async def drop_library_tracks(ctx, scored: list[Scored], limit: int) -> list[Scored]:
    """Remove tracks Navidrome already has (checked for the top `limit` only, to stay polite)."""
    nd = ctx.navidrome
    if not (nd.configured and nd.enabled):
        return scored
    sem = asyncio.Semaphore(4)
    head, tail = scored[:limit], scored[limit:]

    async def check(s: Scored) -> bool:
        async with sem:
            # v2: looser matching; the new prefix drops "not in library" answers cached by the old lookup.
            key = f"nd:has2:{norm(s.cand.artist)}|{norm(s.cand.title)}"

            async def f():
                # None (not found) is cached briefly, so a song another downloader adds shows up soon.
                return True if await nd.find_song(s.cand.artist, s.cand.title) else None
            try:
                return bool(await ctx.cache.get_or_fetch(key, f, 12 * 3600, miss_ttl=2 * 3600, stale=0))
            except Exception:  # noqa: BLE001 - if Navidrome is down, don't block the build
                return False
    have = await asyncio.gather(*[check(s) for s in head])
    return [s for s, h in zip(head, have) if not h] + tail


def _mmr_pick(pool: list[Scored], chosen: list[Scored], one_per_artist: bool) -> Scored | None:
    best, best_v = None, -1e9
    artists = {norm(c.cand.artist) for c in chosen}
    for s in pool:
        if one_per_artist and norm(s.cand.artist) in artists:
            continue
        shared_seed = sum(len(s.seeds & c.seeds) > 0 for c in chosen)
        shared_tag = sum(len(s.cand.tags & c.cand.tags) > 0 for c in chosen)
        v = s.final - 2.6 * shared_seed - 1.8 * shared_tag
        if v > best_v:
            best, best_v = s, v
    return best


def assemble(scored: list[Scored], size: int, quotas: dict[str, int], *, one_per_artist: bool = True) -> list[tuple[Scored, str]]:
    """Fill per-generator quotas, backfill any shortfall by score, MMR-diversified. Returns (track, arm)."""
    pool = sorted(scored, key=lambda s: -s.final)
    chosen: list[tuple[Scored, str]] = []
    picked: list[Scored] = []

    def take(gen: str | None) -> bool:
        cand_pool = [s for s in pool if gen is None or gen in s.generators]
        s = _mmr_pick(cand_pool, picked, one_per_artist)
        if not s:
            return False
        pool.remove(s)
        picked.append(s)
        from .generators import PRIOR
        arm = gen or max(s.generators, key=lambda g: PRIOR.get(g, 0.0))
        chosen.append((s, arm))
        return True

    for gen, q in sorted(quotas.items(), key=lambda x: -x[1]):
        for _ in range(q):
            if len(chosen) >= size or not take(gen):
                break
    while len(chosen) < size and take(None):
        pass
    return chosen


# --------------------------------------------------------------------------------------
async def build_playlist(ctx, playlist_id: int, *, rng: random.Random | None = None) -> dict:
    row = ctx.db.one("SELECT * FROM playlists WHERE id=?", (playlist_id,))
    if not row:
        raise ValueError(f"playlist {playlist_id} not found")
    cfg = json.loads(row["config_json"] or "{}")
    rng = rng or random.Random()
    size = int(cfg.get("size", 25))
    activity.log(f"Building {row['name']} ({size} tracks)", phase="loading taste profile")
    profile = await load_profile(ctx)
    summary: dict = {"playlist": row["name"], "size": size}

    if cfg.get("source") == "history":
        activity.log("Picking from your listening history", phase="picking")
        picks = await _history_picks(ctx, profile, cfg, rng)
        activity.log(f"{len(picks)} tracks picked")
        run_id = _persist(ctx, row, cfg, picks)
        summary.update(run_id=run_id, count=len(picks), tier="history")
        _finish(ctx, row)
        ctx.queue.enqueue("deliver_playlist", {"playlist_id": playlist_id}, dedupe_key=f"deliver:{playlist_id}")
        return summary
    if cfg.get("source") == "mix":
        activity.log("Clustering your library into mixes", phase="picking")
        picks, info = await _mix_picks(ctx, profile, cfg, rng)
        activity.log(f"{len(picks)} tracks picked")
        run_id = _persist(ctx, row, cfg, picks)
        summary.update(**info)
        summary.update(run_id=run_id, count=len(picks), tier=f"mix/{info.get('tier', '-')}")
        _finish(ctx, row)
        if picks:
            _enqueue_followups(ctx, row, cfg, run_id)
        return summary

    picks, info = await discover(ctx, profile, cfg, cfg.get("generators", []), size, rng)
    run_id = _persist(ctx, row, cfg, picks)
    summary.update(run_id=run_id, count=len(picks), **info)
    _finish(ctx, row)
    if picks:
        _enqueue_followups(ctx, row, cfg, run_id)
        activity.log(f"Saved {len(picks)} tracks, downloads and delivery queued")
    return summary


async def discover(ctx, profile: Profile, cfg: dict, names: list[str], size: int,
                   rng: random.Random) -> tuple[list[tuple[Scored, str]], dict]:
    """The discovery pipeline shared by regular playlists and the discovery share of Daily Mixes."""
    activity.log(f"Running {len(names)} sources: {', '.join(names)}", phase="generating")
    cands, info = await run_generators(ctx, profile, names, cfg, rng)
    for g, i in info.items():
        activity.log(f"  {g}: {i['count']} candidates" + (f" (error: {i['error']})" if i.get("error") else ""))
    activity.log(f"Scoring {len(cands)} candidates", phase="scoring")
    scored = merge(cands)
    tier_a(scored, profile, cfg.get("mode", "balanced"))
    ranker = load_ranker(ctx) if cfg.get("use_ml", True) else None
    ml_used = bool(ranker and ranker.predict(scored))
    apply_final(scored)
    scored = filter_candidates(ctx, scored, profile, cfg)
    scored.sort(key=lambda s: -s.final)
    if not cfg.get("include_library", False):
        scored = await drop_library_tracks(ctx, scored, size * 4)
    live = [g for g in names if any(g in s.generators for s in scored)]     # arms that produced something
    quotas = bandit.allocate(ctx.db, live, size, cfg.get("exploration", 0.2), rng) if live else {}
    picks = assemble(scored, size, quotas, one_per_artist=cfg.get("one_per_artist", True))
    activity.log(f"{len(scored)} left after filters, picked {len(picks)} (ranker tier {'B' if ml_used else 'A'})",
                 phase="assembling")
    _store_scores(ctx, profile.user, scored[:200], ml_used)
    return picks, {"generators": info, "quotas": quotas, "tier": "B" if ml_used else "A", "candidates": len(scored)}


# ---- history playlists ---------------------------------------------------------------------------
def _month_bounds(today: date) -> tuple[float, float]:
    first = today.replace(day=1)
    prev = (first.replace(year=first.year - 1, month=12) if first.month == 1 else first.replace(month=first.month - 1))
    return datetime(prev.year, prev.month, 1).timestamp(), datetime(first.year, first.month, 1).timestamp()


def _top_played(ctx, user: str, start: float, end: float, size: int, *, having: str = "", extra_cols: str = "",
                params: tuple = ()) -> list:
    return ctx.db.query(
        "SELECT track_key, title, artist, artist_mbid, recording_mbid, MAX(duration_ms) dur, COUNT(*) n, "
        f"MAX(played_at) last_ts{extra_cols} FROM play_events "
        f"WHERE user=? AND played_at>=? AND played_at<? AND {NOT_SKIPPED} "
        f"GROUP BY track_key {having} ORDER BY n DESC, last_ts DESC LIMIT ?",
        (*params, user, int(start), int(end), size))


def _lib_pick(r, reason: str, score: float) -> tuple[Scored, str]:
    c = Candidate(title=r["title"], artist=r["artist"], generator="history", recording_mbid=r["recording_mbid"],
                  artist_mbid=r["artist_mbid"], duration_ms=r["dur"], reason=reason)
    s = Scored(cand=c, generators={"history"})
    s.final = score
    return s, "history"


async def _history_picks(ctx, profile: Profile, cfg: dict, rng: random.Random) -> list[tuple[Scored, str]]:
    kind, size, t, user = cfg.get("history", "on_repeat"), int(cfg.get("size", 50)), now(), profile.user
    day = 86400
    if kind == "repeat_rewind":
        # heavy rotation 3-12 months ago, quiet in the last 90 days
        rows = _top_played(ctx, user, t - 365 * day, t + day, size * 3,
                           extra_cols=", SUM(CASE WHEN played_at>=? THEN 1 ELSE 0 END) recent",
                           having="HAVING recent=0", params=(int(t - 90 * day),))
        rows = [r for r in rows if r["n"] >= int(cfg.get("min_plays", 3))][:size] if rows else []
        return [_lib_pick(r, f"Played {r['n']}× until {date.fromtimestamp(r['last_ts']):%b %Y}", r["n"]) for r in rows]
    if kind == "time_capsule":
        w = int(cfg.get("window_days", 45)) * day
        rows = _top_played(ctx, user, t - 365 * day - w, t - 365 * day + w, size)
        return [_lib_pick(r, f"This time last year · {r['n']}×", r["n"]) for r in rows]
    if kind == "replay":
        if cfg.get("period") == "year":
            start, end, label = datetime(date.today().year, 1, 1).timestamp(), t + day, f"{date.today().year}"
        else:
            start, end = _month_bounds(date.today())
            label = f"{date.fromtimestamp(start):%B %Y}"
        rows = _top_played(ctx, user, start, end, size)
        return [_lib_pick(r, f"#{i + 1} of {label} · {r['n']}×", r["n"]) for i, r in enumerate(rows)]
    if kind == "rediscover":
        dormant = int(cfg.get("dormant_days", 365)) * day
        rows = _top_played(ctx, user, 0, t + day, size * 4,
                           extra_cols=", SUM(CASE WHEN played_at>=? THEN 1 ELSE 0 END) recent",
                           having="HAVING recent=0", params=(int(t - dormant),))
        rows = [r for r in rows if r["n"] >= int(cfg.get("min_plays", 2))]
        picks = [_lib_pick(r, f"Not played since {date.fromtimestamp(r['last_ts']):%b %Y} · {r['n']}× before", r["n"])
                 for r in rows[: math.ceil(size / 2)]]
        picks += await _never_played(ctx, profile, size - len(picks), rng)
        return picks
    # on_repeat (default)
    rows = _top_played(ctx, user, t - int(cfg.get("days", 30)) * day, t + day, size)
    return [_lib_pick(r, f"Played {r['n']}× in {cfg.get('days', 30)} d", r["n"]) for r in rows]


async def _never_played(ctx, profile: Profile, n: int, rng: random.Random) -> list[tuple[Scored, str]]:
    nd = ctx.navidrome
    if n <= 0 or not (nd.configured and nd.enabled):
        return []
    try:
        songs = await nd.random_songs(400)
    except Exception as e:  # noqa: BLE001
        log.info("random songs failed: %s", e)
        return []
    out = []
    for so in songs:
        if not (so.get("id") and so.get("title") and so.get("artist")):
            continue
        if profile.was_played_within(so.get("musicBrainzId") or "", so["artist"], so["title"], None) or so.get("playCount"):
            continue
        c = Candidate(title=so["title"], artist=so["artist"], generator="history", duration_ms=(so.get("duration") or 0) * 1000,
                      reason="In your library, never played", extra={"nd_song_id": so["id"], "library": True})
        s = Scored(cand=c, generators={"history"})
        s.final = rng.random()
        out.append((s, "history"))
        if len(out) >= n:
            break
    return out


# ---- Daily Mixes -------------------------------------------------------------------------------------
async def mix_clusters(ctx, profile: Profile, *, max_clusters: int = MAX_MIXES) -> list[dict]:
    """Cluster your top-30 artists by MusicBrainz genre tags (greedy Jaccard). Cached for the day so all six
    mixes built in one morning agree on the split."""
    today = date.today().isoformat()
    cached = ctx.db.kv_get("mix_clusters")
    if cached and cached.get("day") == today and cached.get("user") == profile.user:
        return cached["clusters"]
    top = profile.seeds[:30]
    tags: dict[str, set[str]] = {}
    for a in top:
        ts: dict = {}
        if a.get("mbid") and ctx.mb.enabled:
            async def f(m=a["mbid"]):
                return await ctx.mb.artist_tags(m)
            try:
                ts = await ctx.cache.get_or_fetch(f"mb:tags:{a['mbid']}", f, 30 * 86400, miss_ttl=86400) or {}
            except Exception:  # noqa: BLE001
                ts = {}
        tags[a["name"]] = {t for t, _ in sorted(ts.items(), key=lambda x: -x[1]) if t not in JUNK_TAGS and len(t) > 2}
        tags[a["name"]] = set(list(tags[a["name"]])[:6])
    clusters: list[dict] = []
    for rank, a in enumerate(top):
        ts, w = tags[a["name"]], 1.0 / (rank + 1)
        best, best_j = None, 0.0
        for cl in clusters:
            j = len(ts & cl["tags"]) / len(ts | cl["tags"]) if ts and cl["tags"] else 0.0
            if j > best_j:
                best, best_j = cl, j
        if best is not None and (best_j >= 0.2 or len(clusters) >= max_clusters):
            target = best
        elif len(clusters) < max_clusters:
            target = {"tags": set(), "tag_counts": {}, "artists": [], "weight": 0.0}
            clusters.append(target)
        else:
            target = min(clusters, key=lambda c: c["weight"])        # no tags at all: fill the lightest cluster
        target["artists"].append({"name": a["name"], "mbid": a.get("mbid"), "weight": w})
        target["weight"] += w
        target["tags"] |= ts
        for tg in ts:
            target["tag_counts"][tg] = target["tag_counts"].get(tg, 0) + 1
    clusters.sort(key=lambda c: -c["weight"])
    out = [{"label": max(c["tag_counts"], key=c["tag_counts"].get) if c["tag_counts"] else c["artists"][0]["name"],
            "artists": c["artists"], "weight": round(c["weight"], 3)} for c in clusters]
    ctx.db.kv_set("mix_clusters", {"day": today, "user": profile.user, "clusters": out})
    return out


async def _library_for_artists(ctx, profile: Profile, artists: list[dict], n: int,
                               rng: random.Random) -> list[tuple[Scored, str]]:
    nd = ctx.navidrome
    if n <= 0 or not (nd.configured and nd.enabled):
        return []
    names = {norm(a["name"]) for a in artists[:10]}
    plays: dict[str, int] = {}
    for r in ctx.db.query(f"SELECT artist, title, COUNT(*) n FROM play_events WHERE user=? AND {NOT_SKIPPED} "
                          "GROUP BY artist, title", (profile.user,)):
        if norm(r["artist"]) in names:
            k = f"n:{norm(r['artist'])}|{norm(r['title'])}"
            plays[k] = plays.get(k, 0) + r["n"]
    per_artist: list[list[tuple[Scored, str]]] = []
    for a in artists[:10]:
        async def f(name=a["name"]):
            return [{k: s.get(k) for k in ("id", "title", "artist", "duration", "musicBrainzId")}
                    for s in await nd.artist_songs(name, 60)]
        try:
            songs = await ctx.cache.get_or_fetch(f"nd:artist:{norm(a['name'])}", f, 12 * 3600) or []
        except Exception:  # noqa: BLE001
            continue
        lst = []
        for so in songs:
            if not (so.get("id") and so.get("title")):
                continue
            key = f"n:{norm(so['artist'] or a['name'])}|{norm(so['title'])}"
            n_played = plays.get(key, 0) or (1 if key in profile.played else 0)
            c = Candidate(title=so["title"], artist=so["artist"] or a["name"], generator="library",
                          duration_ms=(so.get("duration") or 0) * 1000 or None,
                          reason=f"From your library · {a['name']}",
                          extra={"nd_song_id": so["id"], "library": True})
            s = Scored(cand=c, generators={"library"})
            s.final = n_played + rng.random()
            lst.append((s, "library"))
        lst.sort(key=lambda x: -x[0].final)
        if lst:
            per_artist.append(lst)
    out: list[tuple[Scored, str]] = []
    while len(out) < n and any(per_artist):                     # round-robin across the cluster's artists
        for lst in per_artist:
            if lst and len(out) < n:
                out.append(lst.pop(0))
    return out


async def _mix_picks(ctx, profile: Profile, cfg: dict, rng: random.Random) -> tuple[list[tuple[Scored, str]], dict]:
    idx, size = int(cfg.get("mix_index", 1)) - 1, int(cfg.get("size", 50))
    clusters = await mix_clusters(ctx, profile)
    if idx >= len(clusters):
        return [], {"note": f"only {len(clusters)} taste clusters right now"}
    cl = clusters[idx]
    n_lib = round(size * float(cfg.get("library_ratio", 0.7)))
    lib = await _library_for_artists(ctx, profile, cl["artists"], n_lib, rng)
    sub = Profile(user=profile.user, seeds=[{"mbid": a["mbid"], "name": a["name"], "weight": a["weight"]}
                                            for a in cl["artists"][:4]],
                  artist_plays=profile.artist_plays, played=profile.played, blocked_artists=profile.blocked_artists,
                  blocked_keys=profile.blocked_keys, artist_neg=profile.artist_neg, tags=profile.tags,
                  recent_tracks=profile.recent_tracks, total_plays=profile.total_plays)
    disc, info = await discover(ctx, sub, {**cfg, "max_artist_plays": None}, cfg.get("generators", ["lb_radio"]),
                                size - len(lib), rng)
    for s, _ in disc:
        s.cand.reason = f"Mix · {cl['label']} — {s.cand.reason}"
    # interleave: roughly one discovery track after every two library tracks
    picks, li, di = [], 0, 0
    while li < len(lib) or di < len(disc):
        for _ in range(2):
            if li < len(lib):
                picks.append(lib[li]); li += 1
        if di < len(disc):
            picks.append(disc[di]); di += 1
    ctx.db.kv_set(f"mix_label:{idx + 1}", cl["label"])
    ctx.db.kv_set(f"mix_info:{idx + 1}", {"label": cl["label"], "artists": [a["name"] for a in cl["artists"][:4]],
                                          "n_artists": len(cl["artists"])})
    return picks[:size], {"label": cl["label"], "library": len(lib), "discovery": len(disc), **info}


def _persist(ctx, row, cfg: dict, picks: list[tuple[Scored, str]]) -> str:
    run_id, t = uuid.uuid4().hex[:8], now()
    ctx.db.execute("UPDATE playlist_tracks SET status='retired' WHERE playlist_id=? AND status NOT IN ('promoted','retired')",
                   (row["id"],))
    cooldown = cfg.get("cooldown_days", 14)
    until = PERMANENT if cooldown is None else t + cooldown * 86400
    user = ctx.settings.lb_user or "me"
    for pos, (s, arm) in enumerate(picks):
        c = s.cand
        library = arm in ("history", "library") or bool(c.extra.get("library"))
        ctx.db.insert(
            "INSERT INTO playlist_tracks(playlist_id,run_id,track_key,position,title,artist,artist_mbid,recording_mbid,"
            "duration_ms,generator,reason,score,status,video_id,added_at,in_library,features_json,nd_song_id,popularity) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (row["id"], run_id, c.key, pos, c.title, c.artist, c.artist_mbid, c.recording_mbid, c.duration_ms, arm,
             s.reason, round(s.final, 2), "library" if library else "pending", s.video_id, t, 1 if library else 0,
             None if library else features_json(s), c.extra.get("nd_song_id"), c.popularity))
        if not library:
            ctx.db.execute(
                "INSERT INTO seen_ledger(track_key,user,first_offered,last_offered,times_offered,cooldown_until) "
                "VALUES(?,?,?,?,1,?) ON CONFLICT(track_key,user) DO UPDATE SET last_offered=excluded.last_offered,"
                " times_offered=times_offered+1, cooldown_until=MAX(cooldown_until, excluded.cooldown_until)",
                (c.key, user, t, t, until))
    return run_id


def _store_scores(ctx, user: str, scored: list[Scored], ml_used: bool) -> None:
    t = now()
    ctx.db.executemany(
        "INSERT INTO scores(track_key,user,heuristic,ml,final,reason_codes,tier,scored_at) VALUES(?,?,?,?,?,?,?,?) "
        "ON CONFLICT(track_key,user) DO UPDATE SET heuristic=excluded.heuristic, ml=excluded.ml, final=excluded.final,"
        " reason_codes=excluded.reason_codes, tier=excluded.tier, scored_at=excluded.scored_at",
        [(s.key, user, s.heuristic, s.ml, s.final, json.dumps(sorted(s.generators)), "B" if ml_used else "A", t)
         for s in scored])


def _finish(ctx, row) -> None:
    ctx.db.execute("UPDATE playlists SET last_run=?, next_run=? WHERE id=?",
                   (now(), next_run(row["schedule_cron"]), row["id"]))


def _enqueue_followups(ctx, row, cfg: dict, run_id: str) -> None:
    pid = row["id"]
    if cfg.get("download", True) and ctx.settings.auto_download:
        for r in ctx.db.query("SELECT id FROM playlist_tracks WHERE playlist_id=? AND run_id=? AND status='pending'", (pid, run_id)):
            ctx.queue.enqueue("download_track", {"id": r["id"]}, dedupe_key=f"dl:{r['id']}", max_attempts=2)
    ctx.queue.enqueue("deliver_playlist", {"playlist_id": pid, "waits": 0}, run_at=now() + 30, dedupe_key=f"deliver:{pid}")


# ---- read model for the UI ---------------------------------------------------------------------------
# Every playlist_tracks.status folds into one of these buckets so the UI can say, per playlist, what is
# ready, still in flight, waiting on the user, broken, or gone.
STATE_OF = {"downloaded": "ready", "delivered": "ready", "promoted": "ready", "library": "ready",
            "pending": "working", "downloading": "working", "approved": "working",
            "review": "unsure", "failed": "failed", "expired": "gone"}
STATES = ("ready", "working", "unsure", "failed", "gone")


def track_view(r) -> dict:
    """One playlist_tracks row as the UI shows it: raw fields + state bucket + match confidence + flags."""
    d = dict(r)
    d["state"] = STATE_OF.get(d["status"], "working")
    try:
        d["match"] = json.loads(d.pop("match_json", None) or "null")
    except ValueError:
        d["match"] = None
    flags = []
    if d["status"] != "library":
        if not d.get("recording_mbid"):
            flags.append("no_mbid")          # file can't be MBID-tagged: weaker identity in Navidrome
        m = d["match"] or {}
        if d["state"] == "ready" and m.get("level") == "manual":
            flags.append("manual_pick")
        if d["state"] == "ready" and m.get("level") == "accept" and (
                (m.get("score") or 0) < 90 or any("no duration" in x for x in m.get("reasons") or [])):
            flags.append("weak_match")       # auto-accepted, but only just: worth a listen to confirm
    d["flags"] = flags
    return d


_TRACK_COLS = ("id,position,title,artist,reason,score,status,generator,file_path,error,video_id,recording_mbid,"
               "nd_song_id,in_library,added_at,run_id,match_json")


def tracks_view(ctx, playlist_id: int) -> list[dict]:
    rows = ctx.db.query(f"SELECT {_TRACK_COLS} FROM playlist_tracks WHERE playlist_id=? AND status!='retired' "
                        "ORDER BY position", (playlist_id,))
    return [track_view(r) for r in rows]


def current_tracks(ctx, kind: str) -> list[dict]:
    pl = ctx.db.one("SELECT id FROM playlists WHERE kind=?", (kind,))
    return tracks_view(ctx, pl["id"]) if pl else []


def state_counts(ctx) -> dict[int, dict[str, int]]:
    """{playlist_id: {state: n}} for every playlist's current (non-retired) tracks, in one query."""
    out: dict[int, dict[str, int]] = {}
    for r in ctx.db.query("SELECT playlist_id, status, COUNT(*) n FROM playlist_tracks WHERE status!='retired' "
                          "GROUP BY playlist_id, status"):
        b = out.setdefault(r["playlist_id"], dict.fromkeys(STATES, 0))
        b[STATE_OF.get(r["status"], "working")] += r["n"]
    return out
