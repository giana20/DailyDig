"""Activity panel: per-job progress/log, yt-dlp progress streaming, stuck-download recovery, /api/activity."""
import asyncio
import json
import sys
import time

import pytest
from fastapi.testclient import TestClient

from dailydig import activity, runtime
from dailydig import api as api_mod
from dailydig.config import Settings, set_settings
from dailydig.download import backends, pipeline

from test_download import fake_dl, seed_row  # noqa: F401  (fixture re-export)


def progress_of(ctx, jid):
    return json.loads(ctx.db.one("SELECT progress FROM jobs WHERE id=?", (jid,))["progress"])


def test_parse_progress():
    pct, detail = backends.parse_progress("DDPROG 1048576|4194304|NA|524288|6")
    assert pct == 25 and detail == "1.0 MiB of 4.0 MiB · 512.0 KiB/s · ETA 6s"
    pct, detail = backends.parse_progress("DDPROG 1048576|NA|2097152|NA|NA")   # only an estimate
    assert pct == 50 and detail == "1.0 MiB of ~2.0 MiB"
    assert backends.parse_progress("DDPROG 2048|NA|NA|NA|NA") == (None, "2.0 KiB")
    assert backends.parse_progress("/music/a.opus") is None


async def test_log_is_noop_without_a_job():
    activity.log("nobody listens")        # no job bound (tests, API calls): must not raise
    activity.progress(50, "x")


async def test_ytdlp_output_streams_into_the_job(ctx):
    """Progress lines (even \\r-separated) feed the job's progress; other stdout lines are returned."""
    jid = ctx.queue.enqueue("download_track", {"id": 1})
    job = ctx.queue.claim("w", ["download_track"])
    script = ("import sys,time\n"
              "for d in (0, 512, 1024): sys.stdout.write(f'DDPROG {d}|1024|NA|256|1\\r'); sys.stdout.flush()\n"
              "print('/music/out.opus'); print('boom', file=sys.stderr)")
    tok = activity.begin(ctx.db, job)
    try:
        proc = await asyncio.create_subprocess_exec(sys.executable, "-c", script, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)
        out, err = await backends.YtDlp(ctx)._watch(proc, 30)
    finally:
        activity.end(tok, "Finished")
    assert out == ["/music/out.opus"] and err == ["boom"]
    p = progress_of(ctx, jid)
    msgs = [m for _, m in p["lines"]]
    assert p["phase"] == "done" and p["pct"] is None          # a new phase clears the percent
    assert "yt-dlp: downloading the audio stream" in msgs
    assert any(m.startswith("Stream downloaded (1.0 KiB)") for m in msgs) and msgs[-1] == "Finished"


async def test_worker_records_download_log_and_resumes_stuck_rows(ctx, settings, fake_dl):  # noqa: F811
    async def search(q, limit=5):
        return [{"video_id": "ok1", "title": "Souvlaki Space Dust", "artists": ["Slowdive"], "duration_s": 200}]
    ctx.ytm.search_songs = search
    pid, rid = await seed_row(ctx)
    # an earlier attempt died mid-download (container restart): the row is left "downloading"
    ctx.db.execute("UPDATE playlist_tracks SET status='downloading' WHERE id=?", (rid,))
    jid = ctx.queue.enqueue("download_track", {"id": rid}, dedupe_key=f"dl:{rid}")

    rt = runtime.Runtime(ctx)
    task = asyncio.create_task(rt._worker("w-test"))
    for _ in range(300):
        if ctx.db.one("SELECT state FROM jobs WHERE id=?", (jid,))["state"] in ("done", "failed"):
            break
        await asyncio.sleep(0.1)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert ctx.db.one("SELECT status FROM playlist_tracks WHERE id=?", (rid,))["status"] == "downloaded"
    p = progress_of(ctx, jid)
    msgs = [m for _, m in p["lines"]]
    assert msgs[0] == "Slowdive - Souvlaki Space Dust  [Test PL]"
    assert any(m.startswith("Source: https://music.youtube.com/watch?v=ok1") for m in msgs)
    assert any(m.startswith("Saved to ") for m in msgs) and any(m.startswith("Downloaded: ") for m in msgs)
    assert p["phase"] == "done" and msgs[-1] == "Finished"


async def test_failed_attempt_keeps_its_log_for_the_retry(ctx, settings):
    pid, rid = await seed_row(ctx)

    async def search(q, limit=5):
        raise RuntimeError("YTM is down")
    ctx.ytm.search_songs = search
    jid = ctx.queue.enqueue("download_track", {"id": rid}, dedupe_key=f"dl:{rid}", max_attempts=2)
    rt = runtime.Runtime(ctx)
    task = asyncio.create_task(rt._worker("w-test"))
    for _ in range(100):
        if ctx.db.one("SELECT attempts FROM jobs WHERE id=?", (jid,))["attempts"] >= 1 and \
                ctx.db.one("SELECT state FROM jobs WHERE id=?", (jid,))["state"] != "running":
            break
        await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    j = ctx.db.one("SELECT state, error FROM jobs WHERE id=?", (jid,))
    assert j["state"] == "queued" and "YTM is down" in j["error"]        # waiting for its retry
    p = progress_of(ctx, jid)
    assert p["phase"] == "failed" and "Failed: RuntimeError: YTM is down" in p["lines"][-1][1]


@pytest.fixture
def client(tmp_path, monkeypatch):
    s = Settings(config_dir=str(tmp_path / "c"), music_dir=str(tmp_path / "m"))
    s.lb_user, s.enable_scheduler, s.workers = "tester", False, 1
    set_settings(s)

    async def noop(ctx, job):
        return {}
    monkeypatch.setattr(runtime, "HANDLERS", {"noop": noop})     # the worker must not run real downloads here
    with TestClient(api_mod.app) as c:
        yield c, s


def test_activity_endpoint(client):
    c, _ = client
    ctx = api_mod.app.state.ctx
    pid = ctx.db.one("SELECT id, name FROM playlists ORDER BY id LIMIT 1")
    ins = ("INSERT INTO playlist_tracks(playlist_id,track_key,position,title,artist,status,added_at)"
           " VALUES(?,?,?,?,?,?,?)")
    waiting = ctx.db.insert(ins, (pid["id"], "n:a|one", 0, "One", "A", "pending", time.time()))
    stuck = ctx.db.insert(ins, (pid["id"], "n:a|two", 1, "Two", "A", "downloading", time.time()))
    jid = ctx.queue.enqueue("download_track", {"id": waiting}, dedupe_key=f"dl:{waiting}", run_at=time.time() + 600)
    ctx.db.execute("UPDATE jobs SET error='yt-dlp failed: 403', progress=? WHERE id=?",
                   (json.dumps({"phase": "failed", "lines": [[time.time(), "yt-dlp: HTTP 403"]]}), jid))

    d = c.get("/api/activity").json()
    q = next(j for j in d["queued"] if j["id"] == jid)
    assert q["title"] == "A - One" and q["playlist"] == pid["name"] and q["label"] == "Download"
    assert q["error"] == "yt-dlp failed: 403" and q["progress"]["lines"][0][1] == "yt-dlp: HTTP 403"
    assert [o["id"] for o in d["orphans"]] == [stuck] and d["orphans"][0]["playlist"] == pid["name"]
    assert d["tracks"]["downloading"] == 1 and d["running"] == []
    assert c.get(f"/api/jobs/{jid}").json()["payload"] == {"id": waiting}
    assert c.get("/api/jobs/999999").status_code == 404

    # "Download now" on the stuck row requeues it (keeps its status); a row that has a live job can't be requeued
    assert c.post(f"/api/tracks/{stuck}/retry").json()["ok"]
    assert ctx.db.one("SELECT 1 FROM jobs WHERE dedupe_key=?", (f"dl:{stuck}",))
    assert c.get("/api/activity").json()["orphans"] == []
    assert c.post(f"/api/tracks/{waiting}/retry").status_code == 404
