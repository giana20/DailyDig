"""Download backend: yt-dlp only. Turns a verified YouTube Music video into a tagged audio file
inside the library (configurable layout, synced lyrics, ReplayGain, format choice)."""
from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
from dataclasses import dataclass

from .. import activity
from ..providers.base import ProviderError
from . import files, layout, tagging  # noqa: F401  (files imported for patching in tests)

log = logging.getLogger("dailydig.download")
PROG = "DDPROG "      # prefix of our --progress-template lines, so they can't be mistaken for the file path
PROG_TEMPLATE = ("download:" + PROG + "%(progress.downloaded_bytes)s|%(progress.total_bytes)s|"
                 "%(progress.total_bytes_estimate)s|%(progress.speed)s|%(progress.eta)s")


def _num(v: str) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _size(b: float | None) -> str:
    if b is None:
        return "?"
    for unit in ("B", "KiB", "MiB", "GiB"):
        if b < 1024 or unit == "GiB":
            return f"{b:.0f} {unit}" if unit == "B" else f"{b:.1f} {unit}"
        b /= 1024
    return "?"


def parse_progress(line: str) -> tuple[float | None, str] | None:
    """`DDPROG done|total|estimate|speed|eta` -> (percent or None, human detail)."""
    if not line.startswith(PROG):
        return None
    parts = (line[len(PROG):].split("|") + [""] * 5)[:5]
    done, total, est, speed, eta = (_num(p) for p in parts)
    total = total or est
    pct = done / total * 100 if done is not None and total else None
    bits = [f"{_size(done)} of {'~' if not _num(parts[1]) and est else ''}{_size(total)}" if total else _size(done)]
    if speed:
        bits.append(f"{_size(speed)}/s")
    if eta is not None:
        bits.append(f"ETA {int(eta)}s")
    return pct, " · ".join(bits)


class DownloadError(ProviderError):
    pass


class RetryLater(Exception):
    def __init__(self, delay: float, why: str = ""):
        super().__init__(why or f"retry in {delay:.0f}s")
        self.delay = delay


@dataclass
class DLRequest:
    video_id: str
    url: str
    title: str
    artist: str
    duration_s: float | None = None
    album: str | None = None
    album_id: str | None = None
    thumbnail: str | None = None
    recording_mbid: str | None = None
    artist_mbid: str | None = None


class YtDlp:
    name = "ytdlp"

    def __init__(self, ctx):
        self.ctx = ctx
        sems = ctx.__dict__.setdefault("_dl_sems", {})
        self.sem = sems.setdefault(self.name, asyncio.Semaphore(max(1, ctx.settings.dl_concurrency)))

    async def health(self) -> dict:
        return {"ok": bool(shutil.which("yt-dlp")), "detail": shutil.which("yt-dlp") or "yt-dlp not installed"}

    async def download(self, req: DLRequest) -> str:
        if self.sem.locked():
            activity.log(f"Waiting for a free download slot ({self.ctx.settings.dl_concurrency} at a time)",
                         phase="waiting for slot")
        async with self.sem:
            return await self._download(req)

    async def _metadata(self, req: DLRequest) -> dict:
        meta = {"title": req.title, "artist": req.artist, "album_artist": req.artist, "album": req.album,
                "year": None, "track": None, "tracks_total": None, "cover": req.thumbnail}
        album_id = req.album_id
        if not album_id:  # recover album info from YTM when the search result had none
            try:
                res = await self.ctx.ytm.search_songs(f"{req.artist} {req.title}", limit=5)
                hit = next((r for r in res if r["video_id"] == req.video_id), None)
                if hit:
                    album_id, meta["album"] = hit.get("album_id"), hit.get("album") or meta["album"]
                    meta["cover"] = hit.get("thumbnail") or meta["cover"]
            except Exception:  # noqa: BLE001
                pass
        if album_id:
            try:
                async def f():
                    return await self.ctx.ytm.album_info(album_id, req.video_id)
                info = await self.ctx.cache.get_or_fetch(f"ytm:album:{album_id}:{req.video_id}", f, 30 * 86400,
                                                         miss_ttl=3600)
                if info:
                    meta.update({k: v for k, v in info.items() if v})
            except Exception as e:  # noqa: BLE001
                log.info("album lookup failed for %s: %s", album_id, e)
        if not meta.get("album"):                 # singles: album = track title, like most rippers
            meta["album"], meta["track"] = req.title, 1
        meta["track"] = meta.get("track") or 1
        meta["year"] = meta.get("year") or ""   # unknown year: layout drops the dangling "{year} - "
        return meta

    async def run_ytdlp(self, url: str, workdir: str) -> str:
        """Run yt-dlp into `workdir`; returns the downloaded file path. Separate method so tests can stub it."""
        s = self.ctx.settings
        exe = shutil.which("yt-dlp")
        if not exe:
            raise DownloadError("yt-dlp is not installed in this container")
        os.makedirs(workdir, exist_ok=True)
        have_cookies = os.path.exists(s.cookies_path)
        msg = ""
        for use_cookies in ((False, True) if have_cookies else (False,)):
            cmd = [exe, "-f", "bestaudio/best", "-x", "--audio-format", s.audio_format,
                   "--audio-quality", str(s.audio_quality), "--no-playlist", "--no-warnings",
                   "--newline", "--progress", "--progress-template", PROG_TEMPLATE,
                   "-o", os.path.join(workdir, "%(id)s.%(ext)s"), "--print", "after_move:filepath"]
            if use_cookies:
                local = os.path.join(workdir, "cookies.txt")   # private copy: yt-dlp rewrites it
                shutil.copyfile(s.cookies_path, local)
                cmd += ["--cookies", local]
                activity.log("Retrying with your YouTube cookies")
            cmd.append(url)
            activity.log("yt-dlp: fetching stream info", phase="downloading")
            proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE,
                                                        stderr=asyncio.subprocess.PIPE)
            lines, err_lines = await self._watch(proc, s.dl_timeout)
            if proc.returncode == 0 and lines and os.path.exists(lines[-1]):
                return lines[-1]
            msg = "\n".join(err_lines).strip()
            if msg:
                activity.log("yt-dlp: " + msg.splitlines()[-1])
            if not re.search(r"age|sign in|not a bot|cookies|confirm your", msg, re.I):
                break                       # not an auth problem: retrying with cookies won't help
        hint = ""
        if re.search(r"age|sign in|not a bot|cookies|confirm your", msg, re.I):
            hint = (" [cookies rejected: re-export from a private window (youtube.com) and re-upload]"
                    if have_cookies else " [upload YouTube cookies in Downloader → YouTube cookies]")
        raise DownloadError("yt-dlp failed: " + msg[-300:] + hint)

    async def _watch(self, proc, timeout: float) -> tuple[list[str], list[str]]:
        """Stream yt-dlp's output: progress lines feed the Activity panel, the rest is kept for the result."""
        out: list[str] = []
        err: list[str] = []
        seen = {"started": False, "done": False}

        def on_line(line: str, is_err: bool) -> None:
            p = parse_progress(line)
            if p is None:
                (err if is_err else out).append(line)
                del err[:-40]
                return
            pct, detail = p
            if not seen["started"]:
                seen["started"] = True
                activity.log("yt-dlp: downloading the audio stream")
            activity.progress(pct, detail)
            if pct is not None and pct >= 100 and not seen["done"]:
                seen["done"] = True
                activity.log(f"Stream downloaded ({detail.split(' of ')[-1].split(' ·')[0]}),"
                             f" converting to {self.ctx.settings.audio_format} (ffmpeg)", phase="converting")

        async def pump(stream, is_err: bool) -> None:
            buf = b""
            while True:
                chunk = await stream.read(4096)
                if not chunk:
                    break
                buf += chunk
                *parts, buf = re.split(rb"[\r\n]", buf)
                for part in parts:
                    line = part.decode("utf-8", "replace").strip()
                    if line:
                        on_line(line, is_err)
            if buf.strip():
                on_line(buf.decode("utf-8", "replace").strip(), is_err)

        try:
            await asyncio.wait_for(asyncio.gather(pump(proc.stdout, False), pump(proc.stderr, True), proc.wait()),
                                   timeout=timeout)
        except asyncio.TimeoutError:
            proc.kill()
            raise DownloadError(f"yt-dlp timed out after {timeout}s") from None
        except asyncio.CancelledError:
            proc.kill()
            raise
        return out, err

    async def _download(self, req: DLRequest) -> str:
        s = self.ctx.settings
        activity.log("Fetching album metadata (YouTube Music)", phase="metadata")
        meta = await self._metadata(req)
        activity.log(f"Album: {meta.get('album') or '?'}" + (f" ({meta['year']})" if meta.get("year") else "")
                     + f", track {meta.get('track')}")
        ext = s.audio_format
        target = layout.render(s.path_template, {**meta, "ext": ext, "track": int(meta["track"]),
                                                 "album_artist": meta.get("album_artist") or req.artist},
                               s.discovery_dir, s.ascii_filenames)
        if os.path.exists(target):               # dedupe: same track already stored, reuse it
            activity.log(f"Already on disk, reusing: {target}")
            return target
        work = os.path.join(s.config_dir, "tmp", req.video_id)
        try:
            tmp = await self.run_ytdlp(req.url, work)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.move(tmp, target)
            activity.log(f"Saved to {target}", phase="tagging")
        finally:
            shutil.rmtree(work, ignore_errors=True)
        await asyncio.to_thread(tagging.write_basic_tags, target, meta)
        activity.log("Tags written (title, artist, album, track, year)")
        if s.replaygain:
            activity.log("Applying ReplayGain (track gain)")
            await asyncio.to_thread(tagging.write_replaygain, target)
        folder = os.path.dirname(target)
        await tagging.save_cover(self.ctx, meta.get("cover"), folder)
        if s.fetch_lyrics:
            activity.log("Looking for synced lyrics (lrclib)")
            lrc = await tagging.fetch_lrc(self.ctx, req.artist, req.title, meta.get("album"), req.duration_s)
            activity.log("Lyrics found" if lrc else "No synced lyrics found")
            if lrc:
                with open(os.path.splitext(target)[0] + ".lrc", "w", encoding="utf-8") as fh:
                    fh.write(lrc)
        return target


def choose(settings) -> str:
    return "ytdlp"


def get_backend(ctx) -> YtDlp:
    return YtDlp(ctx)
