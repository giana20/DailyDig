"""Scrobble hub: LB-compatible ingest -> local history (+ skip detection) -> fan-out to any number of sinks.

Sinks live in kv "scrobble_sinks". Types:
- "listenbrainz": any ListenBrainz-compatible server: listenbrainz.org, Koito (http://koito:4110/apis/listenbrainz),
  Maloja (http://maloja:42010/apis/listenbrainz) ...
- "lastfm": Last.fm scrobbling (needs your own API key + secret; the session key comes from the connect flow).

Each forward is its own queued job, so a sink that is down is retried with backoff without blocking the others.

Skip detection: Navidrome sends `playing_now` when a track starts and `single` once it counts as a listen. If a new
track starts before the previous one was scrobbled, the previous one was skipped (< 30 % played) or only partly
played (< 50 %). Those land in play_events with outcome 'skipped' / 'partial' and feed the ranker and bandit.
"""
from __future__ import annotations

import hashlib
import json
import logging
import uuid

from .db import now
from .models import track_key
from .taste import parse_listen, store_events

log = logging.getLogger("dailydig.scrobble")
LASTFM_API = "https://ws.audioscrobbler.com/2.0/"
SKIP_RATIO, PARTIAL_RATIO, SKIP_UNKNOWN_S = 0.3, 0.5, 30
SECRET_FIELDS = ("token", "api_secret", "session_key")


# ---- sinks -----------------------------------------------------------------------------------------
def get_sinks(ctx) -> list[dict]:
    sinks = ctx.db.kv_get("scrobble_sinks")
    if sinks is None:                       # first run / upgrade from the single LB forward toggle
        legacy = ctx.db.kv_get("scrobble_fanout", {"listenbrainz": True})
        sinks = [{"id": "listenbrainz", "name": "ListenBrainz", "type": "listenbrainz", "url": ctx.settings.lb_url,
                  "token": "", "use_env_token": True, "enabled": bool(legacy.get("listenbrainz", True))}]
        ctx.db.kv_set("scrobble_sinks", sinks)
    return sinks


def public_sink(s: dict) -> dict:
    out = {k: v for k, v in s.items() if k not in SECRET_FIELDS}
    for k in SECRET_FIELDS:
        out[f"has_{k}"] = bool(s.get(k))
    return out


def save_sink(ctx, data: dict) -> dict:
    sinks = get_sinks(ctx)
    if data.get("type") not in ("listenbrainz", "lastfm"):
        raise ValueError("type must be listenbrainz or lastfm")
    sid = data.get("id") or uuid.uuid4().hex[:8]
    cur = next((s for s in sinks if s["id"] == sid), None)
    if cur is None:
        cur = {"id": sid, "enabled": True, "use_env_token": False}
        sinks.append(cur)
    for k in ("name", "type", "url", "enabled", "api_key", "use_env_token"):
        if k in data and data[k] is not None:
            cur[k] = data[k]
    for k in SECRET_FIELDS:                 # empty string = keep the stored secret
        if data.get(k):
            cur[k] = data[k]
    if cur["type"] == "listenbrainz" and not cur.get("url"):
        raise ValueError("url is required for ListenBrainz-compatible sinks")
    ctx.db.kv_set("scrobble_sinks", sinks)
    return cur


def delete_sink(ctx, sid: str) -> bool:
    sinks = get_sinks(ctx)
    keep = [s for s in sinks if s["id"] != sid]
    ctx.db.kv_set("scrobble_sinks", keep)
    return len(keep) != len(sinks)


def _token(ctx, sink: dict) -> str:
    return sink.get("token") or (ctx.settings.lb_token if sink.get("use_env_token") else "")


def sink_ready(ctx, sink: dict) -> bool:
    if not sink.get("enabled"):
        return False
    if sink["type"] == "listenbrainz":
        return bool(sink.get("url") and _token(ctx, sink))
    return bool(sink.get("api_key") and sink.get("api_secret") and sink.get("session_key"))


# ---- ingest ----------------------------------------------------------------------------------------------
def _np_entry(l: dict) -> dict | None:
    tm = l.get("track_metadata") or {}
    ai = tm.get("additional_info") or {}
    artist, title = tm.get("artist_name"), tm.get("track_name")
    if not (artist and title):
        return None
    dur = ai.get("duration_ms") or (int(ai["duration"]) * 1000 if ai.get("duration") else None)
    rec = ai.get("recording_mbid") or (tm.get("mbid_mapping") or {}).get("recording_mbid")
    return {"key": track_key(rec, artist, title), "artist": artist, "title": title, "recording_mbid": rec,
            "artist_mbid": (ai.get("artist_mbids") or [None])[0], "duration_ms": dur, "started": now(),
            "scrobbled": False}


def _close_previous(ctx, user: str, prev: dict, t: float) -> str | None:
    """The previous track ended without a scrobble: record a skip / partial play."""
    if prev.get("scrobbled"):
        return None
    elapsed = max(0.0, t - prev["started"])
    dur = (prev.get("duration_ms") or 0) / 1000
    if dur:
        ratio = elapsed / dur
        outcome = "skipped" if ratio < SKIP_RATIO else "partial" if ratio < PARTIAL_RATIO else None
    else:
        outcome = "skipped" if elapsed < SKIP_UNKNOWN_S else None
    if not outcome:
        return None
    ctx.db.execute(
        "INSERT OR IGNORE INTO play_events(user,track_key,recording_mbid,title,artist,artist_mbid,played_at,"
        "duration_ms,listened_ms,source,outcome) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (user, prev["key"], prev.get("recording_mbid"), prev["title"], prev["artist"], prev.get("artist_mbid"),
         int(prev["started"]), prev.get("duration_ms"), int(elapsed * 1000), "ingest", outcome))
    return outcome


def ingest(ctx, body: dict) -> dict:
    kind, payload = body.get("listen_type"), body.get("payload") or []
    user = ctx.settings.lb_user or "me"
    t = now()
    out: dict = {"stored": 0, "closed": None}
    if kind == "playing_now" and payload:
        cur = _np_entry(payload[0])
        prev = ctx.db.kv_get("now_playing")
        if cur:
            if prev and prev["key"] != cur["key"]:
                out["closed"] = _close_previous(ctx, user, prev, t)
            if not prev or prev["key"] != cur["key"] or prev.get("scrobbled"):
                ctx.db.kv_set("now_playing", cur)
    elif kind in ("single", "import"):
        evs = [e for e in (parse_listen(user, {**l, "listened_at": l.get("listened_at") or int(t)}) for l in payload) if e]
        out["stored"] = store_events(ctx, evs)
        prev = ctx.db.kv_get("now_playing")
        if kind == "single" and prev and evs and evs[0]["track_key"] == prev["key"]:
            prev["scrobbled"] = True
            ctx.db.kv_set("now_playing", prev)
    out["forwarded_to"] = enqueue_fanout(ctx, body)
    return out


def enqueue_fanout(ctx, body: dict) -> list[str]:
    kind = body.get("listen_type")
    if kind not in ("single", "import", "playing_now"):
        return []
    digest = hashlib.sha1(json.dumps(body, sort_keys=True).encode()).hexdigest()[:16]
    sent = []
    for s in get_sinks(ctx):
        if not sink_ready(ctx, s):
            continue
        ctx.queue.enqueue("scrobble_forward", {"sink": s["id"], "body": body},
                          dedupe_key=f"scrobble:{s['id']}:{digest}",
                          max_attempts=1 if kind == "playing_now" else 8)   # now-playing is useless later
        sent.append(s["id"])
    return sent


# ---- forwarding ------------------------------------------------------------------------------------------
class ForwardError(RuntimeError):
    pass


async def forward(ctx, sink_id: str, body: dict) -> dict:
    sink = next((s for s in get_sinks(ctx) if s["id"] == sink_id), None)
    if not sink or not sink_ready(ctx, sink):
        return {"skipped": "sink removed or disabled"}
    if sink["type"] == "listenbrainz":
        url = sink["url"].rstrip("/")
        if not url.endswith("/1"):
            url += "/1"
        r = await ctx.http.post(f"{url}/submit-listens", json=body,
                                headers={"Authorization": f"Token {_token(ctx, sink)}"}, timeout=30)
        _stat(ctx, sink_id, r.status_code == 200)
        if r.status_code in (400, 401, 403):
            return {"rejected": r.status_code, "detail": r.text[:200]}       # retrying will not help
        if r.status_code != 200:
            raise ForwardError(f"{sink['name']}: HTTP {r.status_code}")
        return {"ok": True}
    return await _lastfm(ctx, sink, body)


def _stat(ctx, sink_id: str, ok: bool) -> None:
    st = ctx.db.kv_get("scrobble_stats", {})
    e = st.setdefault(sink_id, {"ok": 0, "failed": 0, "last_ok": None, "last_error": None})
    if ok:
        e["ok"] += 1
        e["last_ok"] = now()
    else:
        e["failed"] += 1
        e["last_error"] = now()
    ctx.db.kv_set("scrobble_stats", st)


def lastfm_sig(params: dict, secret: str) -> str:
    raw = "".join(f"{k}{params[k]}" for k in sorted(params) if k not in ("format", "callback"))
    return hashlib.md5((raw + secret).encode("utf-8")).hexdigest()


async def lastfm_call(ctx, sink: dict, params: dict) -> dict:
    p = {**params, "api_key": sink["api_key"]}
    p["api_sig"] = lastfm_sig(p, sink["api_secret"])
    p["format"] = "json"
    r = await ctx.http.post(LASTFM_API, data=p, timeout=30)
    try:
        j = r.json()
    except ValueError:
        j = {}
    if r.status_code >= 500:
        raise ForwardError(f"last.fm: HTTP {r.status_code}")
    if j.get("error"):
        if j["error"] in (11, 16, 29):            # service offline / temporary / rate limit
            raise ForwardError(f"last.fm error {j['error']}: {j.get('message')}")
        return {"rejected": j["error"], "detail": j.get("message")}
    return j


async def _lastfm(ctx, sink: dict, body: dict) -> dict:
    kind = body.get("listen_type")
    items = body.get("payload") or []
    if kind == "playing_now":
        l = items[0] if items else {}
        tm = l.get("track_metadata") or {}
        if not (tm.get("artist_name") and tm.get("track_name")):
            return {"skipped": "incomplete"}
        res = await lastfm_call(ctx, sink, {"method": "track.updateNowPlaying", "artist": tm["artist_name"],
                                            "track": tm["track_name"], "sk": sink["session_key"]})
        _stat(ctx, sink["id"], "rejected" not in res)
        return {"ok": "rejected" not in res}
    params: dict = {"method": "track.scrobble", "sk": sink["session_key"]}
    n = 0
    for l in items[:50]:
        tm = l.get("track_metadata") or {}
        ai = tm.get("additional_info") or {}
        if not (tm.get("artist_name") and tm.get("track_name")):
            continue
        params[f"artist[{n}]"] = tm["artist_name"]
        params[f"track[{n}]"] = tm["track_name"]
        params[f"timestamp[{n}]"] = str(int(l.get("listened_at") or now()))
        if tm.get("release_name"):
            params[f"album[{n}]"] = tm["release_name"]
        if ai.get("duration_ms"):
            params[f"duration[{n}]"] = str(int(ai["duration_ms"] / 1000))
        n += 1
    if not n:
        return {"skipped": "nothing to scrobble"}
    res = await lastfm_call(ctx, sink, params)
    _stat(ctx, sink["id"], "rejected" not in res)
    return {"ok": "rejected" not in res, "count": n}


def lastfm_auth_url(sink: dict, callback: str) -> str:
    from urllib.parse import urlencode
    return "https://www.last.fm/api/auth/?" + urlencode({"api_key": sink["api_key"], "cb": callback})


async def lastfm_finish_auth(ctx, sink_id: str, token: str) -> dict:
    sink = next((s for s in get_sinks(ctx) if s["id"] == sink_id and s["type"] == "lastfm"), None)
    if not sink:
        raise ValueError("unknown Last.fm sink")
    j = await lastfm_call(ctx, sink, {"method": "auth.getSession", "token": token})
    key = ((j or {}).get("session") or {}).get("key")
    if not key:
        raise ValueError(f"Last.fm did not return a session: {j}")
    save_sink(ctx, {"id": sink_id, "type": "lastfm", "session_key": key,
                    "name": sink.get("name") or f"Last.fm ({j['session'].get('name', '')})"})
    return {"ok": True, "user": j["session"].get("name")}
