# DailyDig

Self-hosted music discovery engine for a Navidrome stack: builds scheduled Spotify/YTM-style playlists,
downloads the picks with yt-dlp, verifies and MBID-tags every file, delivers playlists to Navidrome, and
learns from what the user actually plays. One Docker container, one SQLite file, target ~300 MB RAM,
free/keyless data sources only. Single user today (the ListenBrainz user in `DD_LB_USER`).

The owner writes to Claude in Italian; code, comments, commits and docs are in English.

## Commands

```bash
python -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt pytest pytest-asyncio
.venv/Scripts/python -m pytest                       # tests need ffmpeg/ffprobe on PATH
DD_CONFIG_DIR=./config DD_MUSIC_DIR=./music .venv/Scripts/python -m dailydig   # http://localhost:8090
docker compose up -d --build                         # production-style run (needs .env, see .env.example)
```

CI (`.github/workflows/docker.yml`) runs the tests on PRs to `main`; on push to `main` or a tag it also builds and pushes `ghcr.io/giana20/dailydig` (amd64+arm64)
(the image job needs the test job).

## Architecture

Request path: FastAPI (`api.py`) serves REST, SSE (`/api/events`), the single-file SPA (`static/index.html`) and a
ListenBrainz-compatible ingest (`/apis/listenbrainz/1/submit-listens`). All real work goes through the job queue.

```
runtime.py   workers + janitor + cron scheduler (SYSTEM_JOBS + per-playlist cron) -> HANDLERS by job kind
jobs.py      SQLite job queue: claim via UPDATE...RETURNING, leases, heartbeats, fencing on (id, worker_id, attempts),
             named locks (job_locks). reschedule() = retry later without burning an attempt.
context.py   Context = settings + DB + queue + cache + httpx client + providers (ctx.lb, ctx.deezer, ctx.mb, ctx.ytm, ctx.navidrome)
taste.py     LB incremental listen sync, Navidrome stars, Profile (seeds, plays, blocks, artist_neg, tags)
generators.py  candidate sources -> list[Candidate]; GENERATORS, PRIOR (trust), NEEDS (required providers)
ranker.py    merge() dedupes across generators; tier_a() heuristic; PersonalRanker = Tier B (sklearn HGB, ranker.pkl)
bandit.py    Thompson sampling over generators (Beta arms, epsilon floor, daily decay)
playlists.py DEFAULTS (the playlist matrix), build_playlist(): generate -> merge -> score -> filter -> library dedupe
             -> bandit quotas -> MMR assemble -> persist -> enqueue download_track + deliver_playlist
learning.py  label_outcomes() (played/starred = 1, blocked/ignored 10 d = 0) feeds bandit + training rows
download/    matcher (accept/verify/review/reject rules), backends (YtDlp), files (ffprobe validation, anti-fake
             bitrate floor, MBID tags), layout (DD_PATH_TEMPLATE), tagging, pipeline (resolve->match->download->validate->tag)
deliver.py   M3U8 into _Playlists/ + Subsonic playlist sync; waits (rescheduled job) while downloads are running
cleanup.py   staging expiry + promotion of starred tracks (only when DD_DISCOVERY_SUBDIR is set)
providers/   base.Provider (health, failure ratio, fanout shrink, get_json with retries/Retry-After), listenbrainz,
             deezer, musicbrainz, ytm (ytmusicapi, sync calls wrapped in threads)
cache.py / ratelimit.py   kv_cache TTL + stale-while-revalidate + miss_ttl; cross-process slot booking in rate_slots
trending.py  charts table -> RRF fusion (k=60) per region, momentum (delta/velocity/days/peak), viral list
scrobble.py  LB-compatible ingest -> play_events, skip detection (playing_now sequencing), fan-out jobs to sinks
             (LB-compatible URL+token, Last.fm with md5 api_sig); sinks live in kv "scrobble_sinks"
releases.py  upcoming_releases calendar (LB fresh releases, future=true); on release day adds to Release Radar
evaluation.py  hit rate / recall / skip rate / novelty / per-generator precision; weekly rows in eval_reports
providers/charts.py  kworb (Spotify), Apple RSS, Deezer chart, YTM charts; no Shazam (no public endpoint)
```

Playlist kinds (`playlists.DEFAULTS`, each with `enabled`): `config.source` picks the build path: none = discovery
pipeline (generators), `history` = from play_events, `mix` = Daily Mix clusters (artist tags) from the Navidrome
library + a discovery share. `playlists.delivery_mode()`: history/mix = Subsonic playlist (needs `nd_song_id`),
discovery = M3U8 + Subsonic. Genre radars are kinds `genre:<tag>`; Artist Radio is one on-demand kind.

### Conventions

- Raw SQL via `ctx.db` helpers (`query/one/execute/insert/kv_get/kv_set`); no ORM. Schema is `CREATE TABLE IF NOT
  EXISTS` in `db.py`; a new column on an existing table must also be added to `db.MIGRATIONS` (applied with
  ALTER TABLE on startup), or existing users' DBs break.
- Track identity: `models.track_key()` = recording MBID if known, else `n:<norm artist>|<norm title>`. Always
  compare by both keys (see `filter_candidates`, `label_outcomes`). MBIDs are the accuracy flywheel: never drop them.
- External calls go through `ctx.cache.get_or_fetch(key, fn, ttl, miss_ttl=...)`; respect `provider.enabled` and
  `provider.fanout(n)`.
- A failing generator/provider must never sink a build: catch, log, report in the build summary, continue.
- Long or heavy work = a job kind in `runtime.HANDLERS`, never inline in an API handler.
- Config comes only from `DD_*` env vars (`config.py`); UI-changeable settings live in the `kv` table.
- Tests run offline with mocked HTTP (`tests/conftest.py`); add tests for new generators/rules in the same style.
- UI follows the Raycast design system (getdesign.md/raycast): dark-only, surface ladder `--canvas` -> `--surface`
  -> `--surface-elevated` -> `--surface-card`, 1px hairline borders, no shadows, Inter with `ss03`, white `button.p`
  as the only primary action, accent colors (green/yellow/red/blue) only for status. Use the tokens in the `:root`
  block of `static/index.html`; `--bg/--sf/--tx/--mu/--ac/...` are legacy aliases kept for inline styles.

## Design doc vs. reality

The original design doc (Aurral deep dive + yubal dossier + full tech spec) is the north star, but some decisions
were changed on purpose:

- **yubal was removed** (commit 1fc48f1): the downloader is built-in yt-dlp (`download/backends.py`). Don't
  reintroduce yubal unless asked. Other backends (slskd, deemix) would go behind `get_backend()`.
- Downloads go straight into the library by default; `_discovery` staging is opt-in (`DD_DISCOVERY_SUBDIR`).
- Last.fm is never a read dependency (API keys need Pro since 1 Dec 2026). Spotify is import-only (rec endpoints
  are gone).

- v1 is single-user on purpose (owner's choice): no multi-user.
- Generator names feed the Tier B feature vector: adding/removing one invalidates `ranker.pkl` until the nightly
  retrain (it falls back to Tier A meanwhile).

Roadmap from the doc: MVP (done) -> v1 (done on `feat/v1`, minus multi-user) -> v2 (embeddings/sqlite-vec, LLM mood playlists, audio similarity, Blend, Lidarr, Wikidata graph, PWA).
