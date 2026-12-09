"""v1 features: trending, history playlists, Daily Mixes, scrobble hub + skips, release calendar, evaluation."""
import json
import random
import sqlite3
import time
from datetime import date, timedelta

import pytest
from fastapi.testclient import TestClient

from dailydig import (deliver, evaluation, learning, playlists, releases, scrobble, trending)
from dailydig import api as api_mod
from dailydig.config import Settings, set_settings
from dailydig.db import DB
from dailydig.download import layout
from dailydig.providers.charts import parse_kworb

NOW = time.time()
DAY = 86400


def add_play(ctx, artist, title, ts, outcome="completed", key=None):
    ctx.db.execute(
        "INSERT INTO play_events(user,track_key,title,artist,played_at,duration_ms,outcome) VALUES('tester',?,?,?,?,?,?)",
        (key or f"n:{artist.lower()}|{title.lower()}", title, artist, int(ts), 200000, outcome))


def pid_of(ctx, kind):
    return ctx.db.one("SELECT id FROM playlists WHERE kind=?", (kind,))["id"]


def set_cfg(ctx, kind, **changes):
    r = ctx.db.one("SELECT id, config_json FROM playlists WHERE kind=?", (kind,))
    ctx.db.execute("UPDATE playlists SET config_json=? WHERE id=?", (json.dumps({**json.loads(r["config_json"]), **changes}), r["id"]))
    return r["id"]


# ---- small fixes ----------------------------------------------------------------------------------
def test_layout_drops_missing_year(tmp_path):
    p = layout.render("{album_artist}/{year} - {album}/{track:02d} - {title}.{ext}",
                      {"album_artist": "Slowdive", "year": "", "album": "Souvlaki", "track": 1, "title": "Alison",
                       "ext": "opus"}, str(tmp_path))
    assert p.replace("\\", "/").endswith("Slowdive/Souvlaki/01 - Alison.opus")


def test_migration_adds_columns_to_old_db(tmp_path):
    path = str(tmp_path / "old.db")
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE playlist_tracks(id INTEGER PRIMARY KEY AUTOINCREMENT, playlist_id INTEGER, run_id TEXT,"
              " track_key TEXT, title TEXT, status TEXT DEFAULT 'pending')")   # a v0 table, minus later columns
    c.commit()
    c.close()
    DB(path).init()
    cols = {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(playlist_tracks)")}
    assert {"nd_song_id", "popularity"} <= cols


# ---- trending -------------------------------------------------------------------------------------------
KWORB = """<table><tr><td class="np">1</td><td class="np">=</td><td class="text mp"><div><a href="#">Shiva</a> - <a href="#">Acqua Santa</a></div></td></tr>
<tr><td class="np">2</td><td class="np">=</td><td class="text mp"><div><a href="#">Sfera Ebbasta</a> - <a href="#">Victory Lap</a> (w/ <a href="#">Shiva</a>)</div></td></tr></table>"""


def test_parse_kworb():
    rows = parse_kworb(KWORB)
    assert rows == [{"rank": 1, "title": "Acqua Santa", "artist": "Shiva"},
                    {"rank": 2, "title": "Victory Lap", "artist": "Sfera Ebbasta"}]


def store_chart(ctx, day, source, names, region="us"):
    entries = [{"rank": i + 1, "title": t, "artist": a} for i, (a, t) in enumerate(names)]
    ctx.db.execute("INSERT OR REPLACE INTO charts(source,region,date,kind,entries_json) VALUES(?,?,?,?,?)",
                   (source, region, day, "songs", json.dumps(entries)))


def seed_charts(ctx):
    d = lambda n: (date.today() - timedelta(days=n)).isoformat()   # noqa: E731
    base = [("A", "One"), ("B", "Two"), ("C", "Three"), ("D", "Four")]
    store_chart(ctx, d(3), "spotify", base)
    store_chart(ctx, d(1), "spotify", base)
    store_chart(ctx, d(0), "spotify", [("D", "Four"), ("A", "One"), ("E feat. Z", "Five"), ("B", "Two")])
    store_chart(ctx, d(0), "apple", [("D, Someone", "Four"), ("E", "Five (Remastered)"), ("A", "One")])


async def test_fusion_momentum_velocity(ctx):
    ctx.settings.region = "us"
    seed_charts(ctx)
    c = trending.chart(ctx)
    top = {e["title"]: e for e in c["entries"]}
    assert c["entries"][0]["title"] == "Four"                     # #1 on both charts today
    assert top["Four"]["sources"] == {"spotify": 1, "apple": 1}    # "D, Someone" fused with "D"
    assert top["Four"]["velocity"] == 3 and top["Four"]["delta"] == 3
    assert top["Five"]["new"] and trending.momentum_label(top["Five"]) == "new"
    assert top["Four"]["days_on_chart"] == 3 and top["Four"]["peak"] == 1
    assert [e["title"] for e in trending.viral(ctx)][:2] == ["Five", "Four"]   # 101 -> 2 beats 4 -> 1


async def test_trending_playlist_builds(ctx):
    playlists.seed_playlists(ctx)
    ctx.settings.region = "us"
    seed_charts(ctx)
    ctx.navidrome.enabled = False
    pid = set_cfg(ctx, "trending_now", size=3)
    res = await playlists.build_playlist(ctx, pid, rng=random.Random(1))
    rows = playlists.current_tracks(ctx, "trending_now")
    assert res["count"] == 3 and rows[0]["title"] == "Four" and rows[0]["reason"].startswith("Trending #1")


# ---- history playlists ---------------------------------------------------------------------------------
async def test_history_playlists(ctx):
    playlists.seed_playlists(ctx)
    for i in range(5):                                    # heavy 6 months ago, silent since
        add_play(ctx, "Old Fave", "Rewind Me", NOW - 180 * DAY - i * 3600)
    add_play(ctx, "Recent", "Hot", NOW - DAY)
    for i in range(3):                                    # this time last year
        add_play(ctx, "Capsule", "Last Winter", NOW - 365 * DAY + i * 3600)
    for i in range(2):                                    # dormant > 1 year
        add_play(ctx, "Dusty", "Forgotten", NOW - 500 * DAY - i * 3600)
    add_play(ctx, "Skipper", "Skipped", NOW - DAY, outcome="skipped")
    ctx.navidrome.enabled = False

    async def titles(kind):
        await playlists.build_playlist(ctx, pid_of(ctx, kind))
        return [r["title"] for r in playlists.current_tracks(ctx, kind)]

    assert await titles("repeat_rewind") == ["Rewind Me"]
    assert await titles("time_capsule") == ["Last Winter"]
    assert "Forgotten" in await titles("rediscover")
    set_cfg(ctx, "on_repeat", size=10)
    on_repeat = await titles("on_repeat")
    assert "Hot" in on_repeat and "Skipped" not in on_repeat
    assert all(r["status"] == "library" for r in playlists.current_tracks(ctx, "on_repeat"))


# ---- Daily Mixes ------------------------------------------------------------------------------------------
async def test_daily_mix(ctx, monkeypatch):
    playlists.seed_playlists(ctx)
    for i, (artist, mbid) in enumerate([("Slowdive", "m1"), ("Ride", "m2"), ("Burial", "m3"), ("Four Tet", "m4")]):
        for j in range(10 - i):
            ctx.db.execute("INSERT INTO play_events(user,track_key,title,artist,artist_mbid,played_at,outcome) "
                           "VALUES('tester',?,?,?,?,?,'completed')", (f"k{artist}{j}", f"S{j}", artist, mbid, int(NOW - j * 3600)))
    tags = {"m1": {"shoegaze": 5, "dream pop": 3}, "m2": {"shoegaze": 4, "alternative rock": 2},
            "m3": {"electronic": 5, "dubstep": 3}, "m4": {"electronic": 4, "house": 2}}

    async def artist_tags(m):
        return tags[m]
    monkeypatch.setattr(ctx.mb, "artist_tags", artist_tags)
    ctx.settings.navidrome_url, ctx.settings.navidrome_user = "http://nd", "u"

    async def artist_songs(name, limit=60):
        return [{"id": f"{name}-{i}", "title": f"{name} song {i}", "artist": name, "duration": 200} for i in range(6)]
    monkeypatch.setattr(ctx.navidrome, "artist_songs", artist_songs)

    async def find_song(a, t):
        return None
    monkeypatch.setattr(ctx.navidrome, "find_song", find_song)
    ctx.lb.enabled = ctx.deezer.enabled = ctx.ytm.enabled = False      # discovery share comes back empty
    from dailydig.taste import load_profile
    clusters = await playlists.mix_clusters(ctx, await load_profile(ctx))
    assert len(clusters) == 2 and {a["name"] for a in clusters[0]["artists"]} == {"Slowdive", "Ride"}
    assert clusters[0]["label"] == "shoegaze"
    pid = set_cfg(ctx, "daily_mix_2", size=6, library_ratio=1.0)
    res = await playlists.build_playlist(ctx, pid)
    rows = ctx.db.query("SELECT artist, status, nd_song_id FROM playlist_tracks WHERE playlist_id=?", (pid,))
    assert res["label"] == "electronic" and len(rows) == 6
    assert {r["artist"] for r in rows} == {"Burial", "Four Tet"} and all(r["status"] == "library" for r in rows)
    assert all(r["nd_song_id"] for r in rows)
    # each mix describes its own cluster once built; unbuilt ones say which cluster they will take
    info = ctx.db.kv_get("mix_info:2")
    assert playlists.describe("daily_mix_2", {"mix_index": 2}, info) ==         "Your electronic side: Burial and Four Tet, plus a few new faces that fit right in."
    assert playlists.describe("daily_mix_1", {"mix_index": 1}).startswith("Your main sound on loop")
    assert playlists.describe("daily_mix_3", {"mix_index": 3}).startswith("Your third biggest taste cluster")
    assert playlists.describe("daily_mix_4", {"mix_index": 4}, {"label": "Burial", "artists": ["Burial"]})         .startswith("All about Burial")
    assert "Everything orbiting Burial: Four Tet and Loraine James, plus" in playlists.describe(
        "daily_mix_4", {"mix_index": 4}, {"label": "Burial", "artists": ["Burial", "Four Tet", "Loraine James"]})


async def test_subsonic_delivery(ctx, monkeypatch):
    playlists.seed_playlists(ctx)
    pid = pid_of(ctx, "on_repeat")
    ctx.settings.navidrome_url, ctx.settings.navidrome_user = "http://nd", "u"
    ctx.db.insert("INSERT INTO playlist_tracks(playlist_id,title,artist,status,position,nd_song_id) VALUES(?,?,?,?,0,'s1')", (pid, "A", "X", "library"))
    ctx.db.insert("INSERT INTO playlist_tracks(playlist_id,title,artist,status,position) VALUES(?,?,?,?,1)", (pid, "B", "Y", "library"))
    synced = {}

    async def find_song(a, t):
        return {"id": "s2"} if t == "B" else None

    async def sync_playlist(name, ids):
        synced[name] = ids
        return "pl1"
    monkeypatch.setattr(ctx.navidrome, "find_song", find_song)
    monkeypatch.setattr(ctx.navidrome, "sync_playlist", sync_playlist)
    out = await deliver.deliver_playlist(ctx, pid)
    assert out["delivery"] == "subsonic" and synced == {"On Repeat": ["s1", "s2"]} and "m3u8" not in out


# ---- scrobble hub + skips ------------------------------------------------------------------------------------
def listen(artist, title, dur_ms=200000, ts=None):
    l = {"track_metadata": {"artist_name": artist, "track_name": title, "additional_info": {"duration_ms": dur_ms}}}
    if ts:
        l["listened_at"] = ts
    return l


async def test_skip_detection_and_fanout(ctx, monkeypatch):
    ctx.settings.lb_token = "tok"
    scrobble.save_sink(ctx, {"type": "listenbrainz", "name": "Koito", "url": "http://koito:4110/apis/listenbrainz",
                             "token": "kt"})
    clock = {"t": NOW}
    monkeypatch.setattr(scrobble, "now", lambda: clock["t"])
    scrobble.ingest(ctx, {"listen_type": "playing_now", "payload": [listen("A", "Skipped")]})
    clock["t"] += 20                                                      # 10 % of 200 s
    out = scrobble.ingest(ctx, {"listen_type": "playing_now", "payload": [listen("B", "Played")]})
    assert out["closed"] == "skipped" and set(out["forwarded_to"]) == {"listenbrainz"} | {
        s["id"] for s in scrobble.get_sinks(ctx) if s["name"] == "Koito"}
    clock["t"] += 120
    out = scrobble.ingest(ctx, {"listen_type": "single", "payload": [listen("B", "Played", ts=int(clock["t"]))]})
    assert out["stored"] == 1
    clock["t"] += 200
    out = scrobble.ingest(ctx, {"listen_type": "playing_now", "payload": [listen("C", "Next")]})
    assert out["closed"] is None                                        # B was scrobbled: not a skip
    rows = {r["title"]: r["outcome"] for r in ctx.db.query("SELECT title, outcome FROM play_events")}
    assert rows == {"Skipped": "skipped", "Played": "completed"}
    jobs = ctx.db.query("SELECT payload, max_attempts FROM jobs WHERE kind='scrobble_forward'")
    assert len(jobs) == 8 and {j["max_attempts"] for j in jobs} == {1, 8}

    posted = []

    class R:
        status_code = 200
        text = ""

    async def post(url, json=None, headers=None, timeout=None, data=None):
        posted.append((url, headers))
        return R()
    monkeypatch.setattr(ctx.http, "post", post)
    koito = next(s for s in scrobble.get_sinks(ctx) if s["name"] == "Koito")
    assert (await scrobble.forward(ctx, koito["id"], {"listen_type": "single", "payload": []}))["ok"]
    assert posted[0] == ("http://koito:4110/apis/listenbrainz/1/submit-listens", {"Authorization": "Token kt"})
    assert all(k not in scrobble.public_sink(koito) for k in ("token",)) and scrobble.public_sink(koito)["has_token"]


def test_lastfm_signature():
    # documented example shape: sorted key+value pairs, secret appended, md5
    sig = scrobble.lastfm_sig({"method": "auth.getSession", "api_key": "k", "token": "t", "format": "json"}, "s")
    import hashlib
    assert sig == hashlib.md5(b"api_keykmethodauth.getSessiontokents").hexdigest()


async def test_labels_skip_and_repeat(ctx):
    pid = ctx.db.insert("INSERT INTO playlists(kind,name,config_json,schedule_cron) VALUES('x','x','{}','* * * * *')")
    added = NOW - 3 * DAY
    for title in ("Skipped", "Repeat", "Once"):
        ctx.db.insert("INSERT INTO playlist_tracks(playlist_id,track_key,title,artist,generator,status,added_at) "
                      "VALUES(?,?,?,?,?,?,?)", (pid, f"n:art|{title.lower()}", title, "Art", "lb_radio", "delivered", added))
    add_play(ctx, "Art", "Skipped", NOW - DAY, outcome="skipped", key="n:art|skipped")
    add_play(ctx, "Art", "Repeat", NOW - 2 * DAY, key="n:art|repeat")
    add_play(ctx, "Art", "Repeat", NOW - DAY, key="n:art|repeat")
    add_play(ctx, "Art", "Once", NOW - DAY, key="n:art|once")
    out = learning.label_outcomes(ctx)
    labels = {r["title"]: r["label"] for r in ctx.db.query("SELECT title, label FROM playlist_tracks")}
    assert labels == {"Skipped": 0, "Repeat": 1, "Once": 1} and out["labeled"] == 3
    # Repeat (+2) and Once (+1) -> alpha = 1 + 3
    from dailydig import bandit
    assert bandit.get_arms(ctx.db, ["lb_radio"])["lb_radio"] == (4.0, 2.0)


# ---- release calendar -------------------------------------------------------------------------------------------
async def test_release_calendar(ctx, monkeypatch):
    playlists.seed_playlists(ctx)
    soon = (date.today() + timedelta(days=3)).isoformat()

    async def fresh_releases(days=30, future=True):
        return [{"artist_credit_name": "Band", "release_name": "Soon", "release_date": soon, "artist_mbids": ["b1"]}]
    monkeypatch.setattr(ctx.lb, "fresh_releases", fresh_releases)
    out = await releases.sync_calendar(ctx)
    assert out == {"announced": 1, "released": 0}
    ctx.db.execute("UPDATE upcoming_releases SET release_date=?", (date.today().isoformat(),))   # time passes

    async def focus(ctx_, artist, album):
        return {"title": "Single", "id": 9, "duration": 210, "rank": 1000}
    monkeypatch.setattr(releases, "focus_track", focus)
    assert await releases.release_due(ctx) == 1
    rows = playlists.current_tracks(ctx, "release_radar")
    assert rows[0]["title"] == "Single" and rows[0]["status"] == "pending" and rows[0]["reason"] == "Out today · Soon"
    assert ctx.db.one("SELECT COUNT(*) n FROM jobs WHERE kind='download_track'")["n"] == 1
    assert await releases.release_due(ctx) == 0                      # done once


# ---- evaluation ------------------------------------------------------------------------------------------------------
async def test_eval_report(ctx):
    pid = ctx.db.insert("INSERT INTO playlists(kind,name,config_json,schedule_cron) VALUES('x','x','{}','* * * * *')")
    for i, gen in enumerate(["lb_radio", "lb_radio", "deezer_2hop", "deezer_2hop"]):
        ctx.db.insert("INSERT INTO playlist_tracks(playlist_id,track_key,title,artist,generator,status,added_at,in_library,"
                      "features_json,popularity) VALUES(?,?,?,?,?,?,?,0,?,?)",
                      (pid, f"n:a{i}|t{i}", f"T{i}", f"A{i}", gen, "delivered", NOW - 5 * DAY,
                       json.dumps({"f": {"log_plays": 0.0 if i % 2 else 1.0}, "g": [gen]}), 20.0 * i))
    add_play(ctx, "A0", "T0", NOW - 2 * DAY, key="n:a0|t0")              # offered, then discovered
    add_play(ctx, "A2", "T2", NOW - 2 * DAY, outcome="skipped", key="n:a2|t2")
    add_play(ctx, "Elsewhere", "Found Alone", NOW - DAY)                   # discovered without DailyDig
    m = evaluation.run_report(ctx)
    assert m["offered"] == 4 and m["hit_rate"] == 0.25 and m["skip_rate"] == 0.25
    assert m["recall"] == 0.5 and m["discovered"] == 2 and m["novelty"] == 0.5
    assert m["per_generator"]["lb_radio"] == {"offered": 2, "hit_rate": 0.5}
    assert evaluation.reports(ctx)[-1]["offered"] == 4


# ---- API ---------------------------------------------------------------------------------------------------------------
@pytest.fixture
def client(tmp_path):
    s = Settings(config_dir=str(tmp_path / "c"), music_dir=str(tmp_path / "m"))
    s.lb_user, s.enable_scheduler, s.workers = "tester", False, 1
    set_settings(s)
    with TestClient(api_mod.app) as c:
        yield c


def test_api_v1_endpoints(client):
    c = client
    t = c.get("/api/trending").json()
    assert t["entries"] == [] and "spotify" in t["all_sources"]
    assert c.patch("/api/trending/sources", json={"source": "apple", "enabled": False}).json()["disabled_sources"] == ["apple"]
    assert c.patch("/api/trending/sources", json={"source": "nope", "enabled": False}).status_code == 404
    r = c.post("/api/radio", json={"artist": "Slowdive", "lb_mode": "hard", "pop_end": 40}).json()
    assert r["queued"]
    cfg = next(p for p in c.get("/api/playlists").json() if p["kind"] == "artist_radio")["config"]
    assert cfg["artist"] == "Slowdive" and cfg["lb_mode"] == "hard"
    assert c.post("/api/radio", json={"artist": "x", "lb_mode": "wild"}).status_code == 422
    g = c.post("/api/genres", json={"genre": "Shoegaze"}).json()
    assert g["kind"] == "genre:shoegaze" and g["config"]["genre"] == "shoegaze"
    assert [x["kind"] for x in c.get("/api/genres").json()] == ["genre:shoegaze"]
    assert c.delete("/api/genres/shoegaze").json()["ok"] and c.get("/api/genres").json() == []
    sk = c.post("/api/scrobblers", json={"type": "listenbrainz", "name": "Maloja", "url": "http://maloja/apis/listenbrainz",
                                          "token": "secret"}).json()
    assert sk["has_token"] and "token" not in sk
    lst = c.get("/api/scrobblers").json()
    assert any(s["name"] == "Maloja" and s["ready"] for s in lst["sinks"]) and lst["ingest_url"].endswith("/apis/listenbrainz")
    assert c.post("/api/scrobblers", json={"type": "bogus"}).status_code == 422
    assert c.delete(f"/api/scrobblers/{sk['id']}").json()["ok"]
    lf = c.post("/api/scrobblers", json={"type": "lastfm", "name": "Last.fm", "api_key": "k", "api_secret": "s"}).json()
    url = c.get(f"/api/scrobblers/{lf['id']}/lastfm/connect").json()["url"]
    assert url.startswith("https://www.last.fm/api/auth/?api_key=k&cb=")
    ev = c.get("/api/eval").json()
    assert ev["reports"] == [] and ev["current"]["offered"] == 0
    assert c.get("/api/releases/upcoming").json() == []
